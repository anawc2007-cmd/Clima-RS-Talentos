# ==========================================================
# CLIMA UNIFICADO - INMET + OPEN-METEO (+ NOSSA ESTAÇÃO 3D)
# Versão robusta para deploy no Render + Google Sheets
#
# COMO CONFIGURAR (leia antes de rodar):
#
# ── Google Sheets ────────────────────────────────────────
#  1. Acesse https://console.cloud.google.com
#  2. Crie um projeto > ative "Google Sheets API" e
#     "Google Drive API"
#  3. Crie uma "Service Account" e baixe o JSON de credenciais
#  4. No Render, use "Secret Files" para subir esse JSON com o
#     nome "credenciais.json" (fica em /etc/secrets/credenciais.json)
#  5. Crie uma planilha no Google Sheets e compartilhe com
#     o e-mail da Service Account (papel: Editor)
#  6. Configure GSHEETS_NOME e GSHEETS_LINK como variáveis de
#     ambiente no Render (ou deixe os valores padrão abaixo)
#
# requirements.txt: flask, pandas, numpy, requests, gspread,
#                   google-auth, reportlab
#
# O QUE MUDOU NESTA VERSÃO
# ─────────────────────────────────────────────────────────
#  • NOVO: gráficos "Temperatura: média, mínima e máxima — Estação" (hoje hora a
#    hora e últimos 30 dias), só com dados da Estação Meteorológica. Seção nova
#    nos gráficos do site, do PDF e da aba "Gráficos" do Sheets.
#  • NOVO (DADOS FICTÍCIOS): a aba da Estação Meteorológica ganhou colunas de
#    energia: bateria (%, tensão, Wh armazenados) e painel fotovoltaico (Wh
#    gerados na hora e no dia). Veja _energia_ficticia() para trocar pelos
#    valores reais quando a estação passar a medir.
#  • NOVO: a aba da Estação Meteorológica ganhou as colunas "Temp. Média da
#    Hora (°C)", "Temp. Mínima da Hora (°C)" e "Temp. Máxima da Hora (°C)" (calculadas sobre as leituras
#    de minuto a minuto de cada hora). A aba antiga "Diagnóstico" da
#    planilha é apagada automaticamente no próximo ciclo.
#  • NOVO: a tabela e o Google Sheets da "Estação Meteorológica" agora
#    recebem 1 linha POR HORA (a última leitura de cada hora; a chuva é a
#    soma da hora). As leituras minuto a minuto continuam guardadas só na
#    memória (_estacao_completa) para os gráficos e o diagnóstico 3D.
#  • NOVO: aba "NOSSA ESTAÇÃO" (rota /estacao-3d) com a estação em 3D e
#    diagnóstico dos sensores (verde = OK, vermelho = problema), lendo as
#    colunas "Status ..." da planilha da Estação Meteorológica. A API
#    /api/estacao-status entrega o JSON usado pela página.
#  • CORREÇÃO (planilha parada): a escrita no Google Sheets agora
#    - envia só as linhas mais recentes (SHEETS_MAX_LINHAS_TODAS e
#      SHEETS_MAX_LINHAS_FONTE), para não estourar o limite de 10 milhões
#      de células da planilha;
#    - encolhe a grade da aba (resize) antes de limpar, liberando células;
#    - escreve em blocos (SHEETS_TAMANHO_BLOCO linhas por chamada);
#    - registra o erro completo no log (log.exception) em vez de engolir.
#  • A primeira atualização agora roda em segundo plano, para o servidor
#    abrir a porta logo (o Render não derruba o serviço por demora).
#  • Mantido: nos gráficos que comparam várias séries, cada série tem cor +
#    estilo de linha + formato de marcador próprios (site, PDF e Sheets).
#  • A aba "Gráficos" do Sheets usa a marca "layout-v4".
#  • Botão "Baixar PDF dos gráficos" (rota /graficos.pdf), desenhado no
#    servidor com reportlab e guardado em cache até os dados mudarem.
#  • UMA lista de gráficos (_montar_graficos) alimenta site, PDF e Sheets.
#  • INMET pela API de tempo real (ZIP anual só como reserva), retries com
#    backoff, Sheets só reescreve aba que mudou, /status.
# ==========================================================

import io
import logging
import math
import os
import re
import subprocess
import sys
import threading
import time
import zipfile
from datetime import date, datetime, timedelta

import pandas as pd
import requests
from flask import Flask, Response, jsonify, request as flask_request
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ==========================================================
# LOGGING
# ==========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%d/%m/%Y %H:%M:%S",
)
log = logging.getLogger("clima")

# ==========================================================
# DIAGNÓSTICO — registra o resultado de cada coleta, fonte a fonte
# ==========================================================

_diagnostico_lock = threading.Lock()
_diagnostico = {}  # fonte -> {"ok": bool, "registros": int, "detalhe": str, "hora": datetime}

def _marcar_diagnostico(fonte, ok, registros=0, detalhe=""):
    with _diagnostico_lock:
        _diagnostico[fonte] = {
            "ok": ok,
            "registros": registros,
            "detalhe": detalhe,
            "hora": datetime.now(),
        }

# ==========================================================
# ⚙️  CONFIGURAÇÕES PRINCIPAIS
# ==========================================================

LATITUDE  = -30.0397
LONGITUDE = -52.8930

ESTACOES = {
    "B822":  "Cachoeira do Sul",
    "A803":  "Santa Maria Automática",
    "83936": "Santa Maria Convencional",
}

ANO_ATUAL = date.today().year
URL_INMET_BASE = "https://portal.inmet.gov.br/uploads/dadoshistoricos/{ano}.zip"

# De quantas em quantas horas o ciclo de atualização roda (Open-Meteo e
# INMET API de tempo real). O ZIP anual só entra como reserva.
INTERVALO_ATUALIZACAO_HORAS = 1

# ── Google Sheets ────────────────────────────────────────
GSHEETS_ATIVO       = True
GSHEETS_CREDENCIAIS = os.environ.get("GSHEETS_CREDENCIAIS_PATH", "/etc/secrets/credenciais.json")
GSHEETS_NOME        = os.environ.get("GSHEETS_NOME", "Clima Unificado")
GSHEETS_LINK        = os.environ.get(
    "GSHEETS_LINK",
    "https://docs.google.com/spreadsheets/d/1yDFMkt0-Buuijc1LwVc6Sj8Zixk74cc0izi0azvT5sA/edit?gid=192990081#gid=192990081",
)

# Limites de escrita no Sheets (evitam estourar o limite de 10 mi de células)
SHEETS_MAX_LINHAS_TODAS = 1500   # linhas mais recentes de CADA fonte na aba "Todas"
SHEETS_MAX_LINHAS_FONTE = 5000   # linhas mais recentes em cada aba individual
SHEETS_TAMANHO_BLOCO    = 2000   # linhas por chamada de escrita

# ── Estação Meteorológica (planilha externa, fonte adicional) ──────
# Planilha DIFERENTE da de destino: onde a estação física registra os
# dados. O app só LÊ dela e copia para a tabela unificada.
ESTACAO_METEO_SHEET_ID = os.environ.get(
    "ESTACAO_METEO_SHEET_ID",
    "1Vxkjf4LC5h72mAy6rtWfvfz-Bw_sx6LYkklLhIueddU",
)
# Nome da aba a ler. Deixe em branco para usar a primeira aba.
ESTACAO_METEO_ABA = os.environ.get("ESTACAO_METEO_ABA", "")

# ==========================================================
# FONTE → CLASSE CSS
# ==========================================================

FONTE_CSS = {
    "Open-Meteo – Hoje (horário)":       "src-om-hora",
    "Open-Meteo – Previsão (diária)":    "src-om-prev",
    "INMET - Cachoeira do Sul":          "src-cachoeira",
    "INMET - Santa Maria Automática":    "src-sm-auto",
    "INMET - Santa Maria Convencional":  "src-sm-conv",
    "Estação Meteorológica":             "src-estacao-meteo",
    "Dados da Comunidade":               "src-comunidade",
}

# ── Dados da Comunidade (formulário público em /adicionar) ─────────
# Cada envio é gravado numa aba própria ("Dados da Comunidade") dentro
# da MESMA planilha de destino, relida a cada ciclo.
DADOS_COMUNIDADE_ABA = "Dados da Comunidade"
CAMPOS_COMUNIDADE = [
    "Nome/Apelido", "Cidade/Bairro", "Data", "Hora",
    "Temperatura (°C)", "Umidade (%RH)", "Vento (km/h)",
    "Precip. (mm)", "Radiação Solar (W/m²)", "Observação",
]

# ==========================================================
# SESSÃO HTTP COM RETRY/BACKOFF
# ==========================================================

def criar_sessao():
    sessao = requests.Session()
    retry = Retry(
        total=4,
        backoff_factor=2,          # 2s, 4s, 8s, 16s entre tentativas
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "HEAD"],
    )
    adaptador = HTTPAdapter(max_retries=retry)
    sessao.mount("https://", adaptador)
    sessao.mount("http://", adaptador)
    return sessao

sessao_http = criar_sessao()

_om_cache = {}                       # url -> (datetime, json) da última resposta boa
_om_cache_lock = threading.Lock()
_om_chamada_lock = threading.Lock()  # uma chamada por vez (o 429 é por IP compartilhado)
_om_ultima_chamada = 0.0
OM_CACHE_MAX_HORAS = 24              # idade máxima do dado antigo usado como reserva
OM_CACHE_FRESCO_MIN = 50             # dentro desse prazo nem chama a API de novo

def _get_open_meteo(url, tentativas=4):
    """
    GET no Open-Meteo com paciência: o IP do Render gratuito é compartilhado e
    o Open-Meteo responde 429 (limite) com frequência.
    - Resposta recente (< OM_CACHE_FRESCO_MIN) é reaproveitada sem chamar a API.
    - Chamadas são espaçadas (uma por vez, >= 3 s entre elas).
    - Se todas as tentativas falharem, devolve a ÚLTIMA resposta boa dessa mesma
      URL (até OM_CACHE_MAX_HORAS), em vez de deixar o site sem dados. A URL do
      "hoje" leva a data de hoje, então dado de ontem nunca é reaproveitado.
    """
    import random
    global _om_ultima_chamada

    with _om_cache_lock:
        guardado = _om_cache.get(url)
    if guardado and datetime.now() - guardado[0] < timedelta(minutes=OM_CACHE_FRESCO_MIN):
        return guardado[1]

    ultimo = None
    with _om_chamada_lock:
        for n in range(1, tentativas + 1):
            falta = 3 - (time.time() - _om_ultima_chamada)
            if falta > 0:
                time.sleep(falta)
            try:
                r = requests.get(url, timeout=30)
                _om_ultima_chamada = time.time()
                if r.status_code == 429:
                    ultimo = RuntimeError("Open-Meteo 429 (limite de requisições)")
                    espera = 15 * n + random.randint(0, 8)
                    log.warning(f"Open-Meteo 429; tentativa {n}/{tentativas}, aguardando {espera}s...")
                    time.sleep(espera)
                    continue
                r.raise_for_status()
                dados = r.json()
                with _om_cache_lock:
                    _om_cache[url] = (datetime.now(), dados)
                return dados
            except requests.RequestException as e:
                _om_ultima_chamada = time.time()
                ultimo = e
                time.sleep(5 * n)

    if guardado and datetime.now() - guardado[0] < timedelta(hours=OM_CACHE_MAX_HORAS):
        idade = int((datetime.now() - guardado[0]).total_seconds() // 60)
        log.warning(f"Open-Meteo indisponível ({ultimo}); usando a última resposta boa (de {idade} min atrás).")
        return guardado[1]
    raise ultimo

# ==========================================================
# RESERVA: LER O OPEN-METEO DA PRÓPRIA PLANILHA
# ==========================================================
# Quando a API do Open-Meteo recusa (429), o site lê a aba correspondente
# da planilha de destino (onde os mesmos dados foram gravados num ciclo
# anterior). Para "hoje (horário)" só vale dado com a data de hoje.

def _ler_aba_open_meteo(fonte, so_hoje=False):
    """Devolve DataFrame com a aba da planilha (ou vazio se não houver dado válido)."""
    if not GSHEETS_ATIVO:
        return pd.DataFrame()
    try:
        gc = _obter_cliente_gspread()
        sh = _abrir_planilha(gc)
        registros = sh.worksheet(fonte[:100]).get_all_records(numericise_ignore=["all"])
        if not registros:
            return pd.DataFrame()
        df = pd.DataFrame(registros)
        texto = {"Estacao", "Data", "Hora", "Nascer do Sol", "Pôr do Sol"}
        for c in df.columns:
            if c not in texto:
                df[c] = pd.to_numeric(df[c].astype(str).str.replace(",", ".", regex=False),
                                      errors="coerce")
        df["Estacao"] = fonte
        if so_hoje:
            df = df[df["Data"].astype(str).str[:10] == date.today().isoformat()]
        else:
            df = df[df["Data"].astype(str).str[:10] >= date.today().isoformat()]
        return df.reset_index(drop=True)
    except Exception as e:
        log.error(f"Erro ao ler '{fonte}' da planilha (reserva): {e}")
        return pd.DataFrame()

# ==========================================================
# OPEN-METEO: HOJE HORA A HORA
# ==========================================================

def coletar_om_horario():
    log.info("Buscando Open-Meteo – hoje hora a hora...")
    hoje = date.today().isoformat()
    url = (
        f"https://api.open-meteo.com/v1/forecast?"
        f"latitude={LATITUDE}&longitude={LONGITUDE}"
        f"&hourly=temperature_2m,relative_humidity_2m,"
        f"wind_speed_10m,precipitation,weather_code,shortwave_radiation"
        f"&start_date={hoje}&end_date={hoje}"
        f"&timezone=America/Sao_Paulo"
    )
    try:
        dados = _get_open_meteo(url)
        h = dados["hourly"]
        # Total de chuva do dia = soma da precipitação de todas as horas
        chuva_dia = round(sum(v or 0 for v in h["precipitation"]), 1)
        linhas = []
        for i, hora in enumerate(h["time"]):
            linhas.append({
                "Estacao":          "Open-Meteo – Hoje (horário)",
                "Data":             hora[:10],
                "Hora":             hora[11:] + ":00",
                "Temperatura (°C)": h["temperature_2m"][i],
                "Umidade (%RH)":    h["relative_humidity_2m"][i],
                "Vento (km/h)":     h["wind_speed_10m"][i],
                "Precip. (mm)":     h["precipitation"][i],
                "Cód. Clima":       h["weather_code"][i],
                "Radiação Solar (W/m²)": h["shortwave_radiation"][i],
                "Chuva do dia (mm)": chuva_dia,
            })
        log.info(f"OK: {len(linhas)} horas do dia de hoje (Open-Meteo)")
        df = pd.DataFrame(linhas)
        _marcar_diagnostico("Open-Meteo – Hoje (horário)", True, len(df))
        return df
    except Exception as e:
        log.error(f"Erro Open-Meteo horário: {e}")
        df_res = _ler_aba_open_meteo("Open-Meteo – Hoje (horário)", so_hoje=True)
        if not df_res.empty:
            log.warning(f"Open-Meteo horário: usando {len(df_res)} linhas de hoje lidas da planilha.")
            _marcar_diagnostico("Open-Meteo – Hoje (horário)", True, len(df_res),
                                f"da planilha (API falhou: {e})")
            return df_res
        _marcar_diagnostico("Open-Meteo – Hoje (horário)", False, 0, str(e))
        return pd.DataFrame()

# ==========================================================
# OPEN-METEO: PREVISÃO DIÁRIA (próximos 16 dias)
# ==========================================================

def coletar_om_diario():
    log.info("Buscando Open-Meteo – previsão diária...")
    url = (
        f"https://api.open-meteo.com/v1/forecast?"
        f"latitude={LATITUDE}&longitude={LONGITUDE}"
        f"&daily=temperature_2m_max,temperature_2m_min,"
        f"precipitation_sum,wind_speed_10m_max,"
        f"weather_code,sunrise,sunset,shortwave_radiation_sum"
        f"&forecast_days=16"
        f"&timezone=America/Sao_Paulo"
    )
    try:
        dados = _get_open_meteo(url)
        d = dados["daily"]
        linhas = []
        for i, dia in enumerate(d["time"]):
            linhas.append({
                "Estacao":           "Open-Meteo – Previsão (diária)",
                "Data":              dia,
                "Hora":              "—",
                "Temp. Máx (°C)":    d["temperature_2m_max"][i],
                "Temp. Mín (°C)":    d["temperature_2m_min"][i],
                "Precip. (mm)":      d["precipitation_sum"][i],
                "Vento Máx (km/h)":  d["wind_speed_10m_max"][i],
                "Cód. Clima":        d["weather_code"][i],
                "Nascer do Sol":     d["sunrise"][i],
                "Pôr do Sol":        d["sunset"][i],
                "Radiação Solar (MJ/m²)": d["shortwave_radiation_sum"][i],
            })
        log.info(f"OK: {len(linhas)} dias de previsão (Open-Meteo)")
        df = pd.DataFrame(linhas)
        _marcar_diagnostico("Open-Meteo – Previsão (diária)", True, len(df))
        return df
    except Exception as e:
        log.error(f"Erro Open-Meteo diário: {e}")
        df_res = _ler_aba_open_meteo("Open-Meteo – Previsão (diária)")
        if not df_res.empty:
            log.warning(f"Open-Meteo diário: usando {len(df_res)} linhas lidas da planilha.")
            _marcar_diagnostico("Open-Meteo – Previsão (diária)", True, len(df_res),
                                f"da planilha (API falhou: {e})")
            return df_res
        _marcar_diagnostico("Open-Meteo – Previsão (diária)", False, 0, str(e))
        return pd.DataFrame()

# ==========================================================
# GSPREAD — CLIENTE COMPARTILHADO
# ==========================================================

_gspread_cliente_cache = None

def _abrir_planilha(gc):
    """Abre a planilha de destino pelo ID do GSHEETS_LINK (mais confiável que pelo nome)."""
    m = re.search(r"/d/([a-zA-Z0-9_-]+)", GSHEETS_LINK or "")
    return gc.open_by_key(m.group(1)) if m else gc.open(GSHEETS_NOME)

def _obter_cliente_gspread():
    """
    Cria (uma única vez) e reutiliza o cliente autenticado do gspread,
    tanto para ler a planilha da Estação Meteorológica quanto para
    escrever na planilha de destino.
    """
    global _gspread_cliente_cache
    if _gspread_cliente_cache is not None:
        return _gspread_cliente_cache

    import gspread
    from google.oauth2.service_account import Credentials

    if not os.path.exists(GSHEETS_CREDENCIAIS):
        raise RuntimeError(f"Credenciais não encontradas em {GSHEETS_CREDENCIAIS}")

    escopos = [
        "https://spreadsheets.google.com/feeds",
        "https://www.googleapis.com/auth/drive",
    ]
    creds = Credentials.from_service_account_file(GSHEETS_CREDENCIAIS, scopes=escopos)
    _gspread_cliente_cache = gspread.authorize(creds)
    log.info(f"Service Account em uso (compartilhe a planilha com este e-mail): {creds.service_account_email}")
    return _gspread_cliente_cache

# ==========================================================
# ESTAÇÃO METEOROLÓGICA (planilha externa, fonte adicional)
# ==========================================================

_estacao_completa = pd.DataFrame()   # leituras minuto a minuto (só em memória)

# ── Energia da estação (DADOS FICTÍCIOS por enquanto) ──────────────
CAPACIDADE_BATERIA_WH = 840     # 12 V x 70 Ah (bateria estacionária)
POTENCIA_PAINEL_W     = 20      # pico do painel fotovoltaico

COLUNAS_ENERGIA = [
    "Bateria Carga (%)",
    "Bateria Tensão (V)",
    "Bateria Energia Armazenada (Wh)",
    "Painel Energia Gerada na Hora (Wh)",
    "Painel Energia Gerada no Dia (Wh)",
]

def _energia_ficticia(dia, hora):
    """
    SIMULAÇÃO: curva solar em sino (6h-18h), com um fator de nebulosidade que
    varia por dia. Devolve (carga_%, tensão_V, energia_Wh, gerada_hora_Wh,
    gerada_dia_Wh). Quando a estação medir de verdade, troque esta função
    pela leitura das colunas reais da planilha.
    """
    nublado = 0.7 + 0.3 * ((dia.toordinal() * 37) % 10) / 10    # 0,70 a 0,97

    def gera(h):
        return POTENCIA_PAINEL_W * nublado * math.sin(math.pi * (h - 6) / 12) if 6 <= h <= 18 else 0.0

    pct = max(0.0, min(100.0, 70 + 25 * math.sin(math.pi * (hora - 9) / 12)))   # sobe de dia, cai de noite
    return (
        round(pct, 1),
        round(11.6 + pct * 0.027, 2),
        round(pct / 100 * CAPACIDADE_BATERIA_WH),
        round(gera(hora), 1),
        round(sum(gera(h) for h in range(0, hora + 1)), 1),
    )

def _parse_datas(serie):
    """Datas dd/mm/aaaa ou aaaa-mm-dd (ISO não pode ser lido com dayfirst, senão troca dia e mês)."""
    txt = serie.astype(str)
    iso = txt.str.match(r"^\d{4}-\d{2}-\d{2}")
    out = pd.Series(pd.NaT, index=serie.index, dtype="datetime64[ns]")
    out[iso] = pd.to_datetime(txt[iso].str[:10], errors="coerce")
    out[~iso] = pd.to_datetime(txt[~iso], dayfirst=True, errors="coerce")
    return out

# Nomes que a planilha da estação pode usar para as medições REAIS de energia
# (todas as palavras de uma tupla precisam aparecer no nome da coluna, sem acento).
ENERGIA_REAL = {
    "Bateria Carga (%)":                  [("bater", "carga"), ("bater", "%"), ("bater", "nivel")],
    "Bateria Tensão (V)":                 [("bater", "tens"), ("bater", "volt")],
    "Bateria Energia Armazenada (Wh)":    [("bater", "energia"), ("bater", "wh")],
    "Painel Energia Gerada na Hora (Wh)": [("painel", "hora"), ("painel", "gerad"), ("solar", "gerad")],
    "Painel Energia Gerada no Dia (Wh)":  [("painel", "dia"), ("painel", "acumul")],
}

def _achar_coluna_energia(reduzido, nome):
    for c in reduzido.columns:
        n = _normalizar_texto(c)
        if "status" in n:
            continue
        if "na Hora" in nome and " dia" in " " + n:      # coluna do dia não vale para a da hora
            continue
        for tokens in ENERGIA_REAL[nome]:
            if all(t in n for t in tokens):
                return c
    return None

def _adicionar_energia_ficticia(reduzido, c_data, c_hora):
    """
    Acrescenta as colunas de energia à tabela horária da estação. A cada
    ciclo (de hora em hora), se a planilha da estação já tiver a medição real
    de uma coluna, o valor real é usado; onde não houver (coluna ausente ou
    célula vazia), entra o valor simulado. A coluna de origem diz qual foi.
    """
    datas = _parse_datas(reduzido[c_data])
    horas = pd.to_numeric(reduzido[c_hora].astype(str).str.extract(r"(\d{1,2})")[0], errors="coerce")
    sim = []
    for d, h in zip(datas, horas):
        if pd.isna(d) or pd.isna(h):
            sim.append((None,) * len(COLUNAS_ENERGIA))
        else:
            sim.append(_energia_ficticia(d.date(), int(h)))

    achadas = {nome: _achar_coluna_energia(reduzido, nome) for nome in COLUNAS_ENERGIA}  # antes de criar as nossas
    usou_real = pd.Series(False, index=reduzido.index)
    usou_sim  = pd.Series(False, index=reduzido.index)
    for k, nome in enumerate(COLUNAS_ENERGIA):
        simulado = pd.Series([l[k] for l in sim], index=reduzido.index, dtype="float64")
        c_real = achadas[nome]
        if c_real is not None:
            real = pd.to_numeric(reduzido[c_real].astype(str).str.replace(",", ".", regex=False),
                                 errors="coerce")
            log.info(f"Estação: energia '{nome}' lida da coluna real '{c_real}'.")
        else:
            real = pd.Series(float("nan"), index=reduzido.index)
        tem_real = real.notna()
        reduzido[nome] = real.where(tem_real, simulado)
        usou_real |= tem_real
        usou_sim  |= (~tem_real) & simulado.notna()

    origem = pd.Series("Fictício (simulação)", index=reduzido.index)
    origem[usou_real & ~usou_sim] = "Real (planilha da estação)"
    origem[usou_real & usou_sim]  = "Misto (real + simulação)"
    reduzido["Energia — origem dos dados"] = origem

def _reduzir_para_horario(df):
    """
    Mantém 1 linha por hora (a última leitura de cada hora).
    A chuva da linha vira a SOMA da hora, para não perder precipitação, e
    entram três colunas novas: temperatura média, mínima e máxima da hora.
    """
    norm = {c: _normalizar_texto(c) for c in df.columns}
    c_data = next((c for c, n in norm.items() if "data" in n), None)
    c_hora = next((c for c, n in norm.items() if "hora" in n), None)
    if c_data is None or c_hora is None:
        return df                      # sem data/hora não dá para agrupar

    hora = df[c_hora].astype(str).str.extract(r"(\d{1,2})")[0].fillna("")
    chave = df[c_data].astype(str) + " " + hora

    reduzido = df.loc[~chave.duplicated(keep="last")].copy()

    c_chuva = next((c for c, n in norm.items()
                    if any(t in n for t in ("precipita", "chuva", "pluv")) and "status" not in n), None)
    if c_chuva:
        soma = (pd.to_numeric(df[c_chuva].astype(str).str.replace(",", ".", regex=False),
                              errors="coerce")
                .groupby(chave).sum(min_count=1))
        reduzido[c_chuva] = chave.loc[reduzido.index].map(soma)

    # Média e mínima da temperatura DENTRO de cada hora (usa as leituras de
    # minuto a minuto; valores fora de -20..60 °C são descartados como erro).
    c_temp = next((c for c, n in norm.items()
                   if "temp" in n and "tempo" not in n
                   and not any(x in n for x in ("bmp", "max", "min", "media", "orvalho", "status"))), None)
    if c_temp is None:
        log.warning("Estação: coluna de temperatura não encontrada; colunas média/mínima da hora "
                    f"não foram criadas. Colunas da planilha: {list(df.columns)}")
    else:
        log.info(f"Estação: média/mínima da hora calculadas a partir da coluna '{c_temp}'.")
    if c_temp:
        t = pd.to_numeric(df[c_temp].astype(str).str.replace(",", ".", regex=False), errors="coerce")
        t = t.where((t > -20) & (t < 60))
        grp = t.groupby(chave)
        pos = reduzido.columns.get_loc(c_temp) + 1
        reduzido.insert(pos, "Temp. Média da Hora (°C)", chave.loc[reduzido.index].map(grp.mean()).round(1))
        reduzido.insert(pos + 1, "Temp. Mínima da Hora (°C)", chave.loc[reduzido.index].map(grp.min()).round(1))
        reduzido.insert(pos + 2, "Temp. Máxima da Hora (°C)", chave.loc[reduzido.index].map(grp.max()).round(1))
    _adicionar_energia_ficticia(reduzido, c_data, c_hora)
    return reduzido

def coletar_estacao_meteorologica():
    """
    Lê os dados da planilha da estação meteorológica física e devolve
    como DataFrame, com a coluna "Estacao" preenchida.

    A planilha tem 1 leitura por minuto. A base completa fica em memória
    (_estacao_completa) para os gráficos e o diagnóstico 3D; a tabela e o
    Google Sheets recebem só 1 linha por hora.

    IMPORTANTE: essa planilha precisa estar compartilhada (Leitor ou
    Editor) com o e-mail da Service Account — senão a leitura falha.

    Se a planilha tiver coluna de radiação solar, ela entra
    automaticamente junto com as demais colunas.
    """
    global _estacao_completa

    if not ESTACAO_METEO_SHEET_ID:
        return pd.DataFrame()

    log.info("Buscando dados da Estação Meteorológica (planilha externa)...")
    try:
        gc = _obter_cliente_gspread()
        sh = gc.open_by_key(ESTACAO_METEO_SHEET_ID)
        ws = sh.worksheet(ESTACAO_METEO_ABA) if ESTACAO_METEO_ABA else sh.sheet1
        registros = ws.get_all_records(numericise_ignore=["all"])
        if not registros:
            log.warning("Planilha da Estação Meteorológica está vazia.")
            return pd.DataFrame()
        df = pd.DataFrame(registros)

        _estacao_completa = df.copy()            # minuto a minuto, para gráficos e 3D

        df = _reduzir_para_horario(df)           # 1 linha por hora para a tabela/Sheets
        df.insert(0, "Estacao", "Estação Meteorológica")
        log.info(f"OK: {len(registros)} leituras da Estação -> {len(df)} linhas horárias")
        _marcar_diagnostico("Estação Meteorológica", True, len(df))
        return df
    except Exception as e:
        log.error(f"Erro ao ler a planilha da Estação Meteorológica: {e}")
        _marcar_diagnostico("Estação Meteorológica", False, 0, str(e))
        return pd.DataFrame()

# ==========================================================
# DADOS DA COMUNIDADE (formulário público em /adicionar)
# ==========================================================

def coletar_dados_comunidade():
    """
    Relê a aba "Dados da Comunidade" (mesma planilha de destino) e devolve
    como DataFrame, para entrar junto na tabela unificada.
    """
    if not GSHEETS_ATIVO:
        return pd.DataFrame()

    import gspread

    try:
        gc = _obter_cliente_gspread()
        sh = _abrir_planilha(gc)
        try:
            ws = sh.worksheet(DADOS_COMUNIDADE_ABA)
        except gspread.exceptions.WorksheetNotFound:
            return pd.DataFrame()
        registros = ws.get_all_records(numericise_ignore=["all"])
        if not registros:
            return pd.DataFrame()
        df = pd.DataFrame(registros)
        df.insert(0, "Estacao", "Dados da Comunidade")
        _marcar_diagnostico("Dados da Comunidade", True, len(df))
        return df
    except Exception as e:
        log.error(f"Erro ao ler dados da comunidade: {e}")
        _marcar_diagnostico("Dados da Comunidade", False, 0, str(e))
        return pd.DataFrame()

def _salvar_dados_comunidade(linhas):
    """
    Grava várias linhas de uma vez (append_rows) na aba "Dados da
    Comunidade", criando a aba com o cabeçalho se ainda não existir.

    Como qualquer CSV é aceito, o cabeçalho da aba é ajustado
    dinamicamente: colunas novas são acrescentadas ao final do cabeçalho
    existente, sem apagar nem reordenar o que já estava lá.
    """
    if not linhas:
        return
    if not GSHEETS_ATIVO:
        raise RuntimeError("Google Sheets desativado; não é possível salvar envios do formulário.")

    import gspread

    gc = _obter_cliente_gspread()
    sh = _abrir_planilha(gc)

    colunas_envio = []
    for linha in linhas:
        for col in linha.keys():
            if col not in colunas_envio:
                colunas_envio.append(col)

    try:
        ws = sh.worksheet(DADOS_COMUNIDADE_ABA)
        cabecalho_atual = ws.row_values(1)
    except gspread.exceptions.WorksheetNotFound:
        ws = sh.add_worksheet(
            title=DADOS_COMUNIDADE_ABA, rows=1000, cols=max(len(colunas_envio), 1)
        )
        cabecalho_atual = []

    colunas_novas   = [c for c in colunas_envio if c not in cabecalho_atual]
    cabecalho_final = cabecalho_atual + colunas_novas

    if cabecalho_final != cabecalho_atual:
        ws.update([cabecalho_final])

    valores = [[str(linha.get(campo, "")) for campo in cabecalho_final] for linha in linhas]
    ws.append_rows(valores)

# ── Reconhecimento das colunas do CSV enviado pela pessoa ──────────
ALIASES_COMUNIDADE = {
    "nome": "Nome/Apelido", "apelido": "Nome/Apelido", "nome/apelido": "Nome/Apelido",
    "nome apelido": "Nome/Apelido",
    "cidade": "Cidade/Bairro", "bairro": "Cidade/Bairro", "cidade/bairro": "Cidade/Bairro",
    "cidade bairro": "Cidade/Bairro", "local": "Cidade/Bairro", "localidade": "Cidade/Bairro",
    "data": "Data",
    "hora": "Hora",
    "temperatura": "Temperatura (°C)", "temp": "Temperatura (°C)",
    "temperatura (°c)": "Temperatura (°C)", "temperatura c": "Temperatura (°C)",
    "temperatura (c)": "Temperatura (°C)",
    "umidade": "Umidade (%RH)", "umidade (%rh)": "Umidade (%RH)", "umidade %": "Umidade (%RH)",
    "vento": "Vento (km/h)", "vento (km/h)": "Vento (km/h)", "vento km/h": "Vento (km/h)",
    "precipitacao": "Precip. (mm)", "precip": "Precip. (mm)", "precip. (mm)": "Precip. (mm)",
    "chuva": "Precip. (mm)", "chuva (mm)": "Precip. (mm)",
    "radiacao": "Radiação Solar (W/m²)", "radiacao solar": "Radiação Solar (W/m²)",
    "radiacao solar (w/m2)": "Radiação Solar (W/m²)", "radiacao (w/m2)": "Radiação Solar (W/m²)",
    "observacao": "Observação", "observacoes": "Observação", "obs": "Observação",
    "comentario": "Observação", "comentarios": "Observação",
}

def _normalizar_texto(txt):
    """Minúsculas, sem acento e sem espaços nas pontas."""
    import unicodedata
    txt = str(txt).strip().lower()
    txt = "".join(c for c in unicodedata.normalize("NFKD", txt) if not unicodedata.combining(c))
    return txt

def _mapear_colunas_csv(df):
    renomear = {}
    for col in df.columns:
        chave = _normalizar_texto(col)
        if chave in ALIASES_COMUNIDADE:
            renomear[col] = ALIASES_COMUNIDADE[chave]
    return df.rename(columns=renomear)

def _processar_csv_comunidade(conteudo_bytes, nome_padrao):
    """
    Lê o CSV enviado e devolve (linhas_validas, total, ignoradas).

    ACEITA QUALQUER CSV, com qualquer conjunto de colunas. Colunas com
    nomes reconhecidos (ALIASES_COMUNIDADE) são renomeadas para o padrão;
    as demais são mantidas como vieram. Separador por vírgula ou ponto e
    vírgula (detecção automática); tenta UTF-8 e cai para Latin-1.
    """
    texto = None
    for encoding in ("utf-8-sig", "latin1"):
        try:
            texto = conteudo_bytes.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    if texto is None:
        raise ValueError("Não foi possível ler a codificação do arquivo.")

    df = pd.read_csv(io.StringIO(texto), sep=None, engine="python")
    df = _mapear_colunas_csv(df)
    df.columns = [str(c).strip() for c in df.columns]
    df = df.fillna("").astype(str)
    for col in df.columns:
        df[col] = df[col].str.strip()

    agora = datetime.now()
    total = len(df)

    if "Nome/Apelido" not in df.columns:
        df["Nome/Apelido"] = ""
    df.loc[df["Nome/Apelido"] == "", "Nome/Apelido"] = nome_padrao or "Anônimo"

    if "Data" not in df.columns:
        df["Data"] = ""
    df.loc[df["Data"] == "", "Data"] = agora.strftime("%Y-%m-%d")

    if "Hora" not in df.columns:
        df["Hora"] = ""
    df.loc[df["Hora"] == "", "Hora"] = agora.strftime("%H:%M")

    ordem_conhecida = [c for c in CAMPOS_COMUNIDADE if c in df.columns]
    extras          = [c for c in df.columns if c not in CAMPOS_COMUNIDADE]
    df = df[ordem_conhecida + extras]

    linhas_validas = []
    for _, row in df.iterrows():
        linha = row.to_dict()
        outros_valores = [v for k, v in linha.items() if k not in ("Nome/Apelido", "Data", "Hora")]
        if outros_valores and not any(v.strip() for v in outros_valores):
            continue
        linhas_validas.append(linha)

    ignoradas = total - len(linhas_validas)
    return linhas_validas, total, ignoradas

# ==========================================================
# INMET — API de tempo real (fonte principal) + ZIP anual (reserva)
# ==========================================================
#
# 1) API de tempo real (apitempo.inmet.gov.br): dado hora a hora.
# 2) ZIP histórico anual: passa por controle de qualidade (1-3 semanas
#    de atraso). Usado só como RESERVA.
#
# Ambas já trazem a coluna de radiação solar quando disponível; como o
# código só repassa as colunas devolvidas, ela aparece sem alterações.

URL_INMET_API_BASE = "https://apitempo.inmet.gov.br/estacao/{inicio}/{fim}/{codigo}"

def coletar_inmet_api():
    """
    Busca o dado hora a hora mais recente de cada estação via API de
    tempo real do INMET (últimos 2 dias, como margem de segurança).
    Retorna DataFrame vazio se a API não responder para NENHUMA estação.
    """
    hoje    = date.today()
    inicio  = (hoje - timedelta(days=2)).isoformat()
    fim     = hoje.isoformat()

    blocos = []
    for codigo, cidade in ESTACOES.items():
        url = URL_INMET_API_BASE.format(inicio=inicio, fim=fim, codigo=codigo)
        fonte_diag = f"INMET (API) - {cidade}"
        try:
            resp = sessao_http.get(url, timeout=30)
            resp.raise_for_status()
            registros = resp.json()
            if not registros or not isinstance(registros, list):
                log.warning(f"API de tempo real do INMET sem dados para {cidade} ({codigo}) no período pedido.")
                _marcar_diagnostico(fonte_diag, False, 0, "resposta vazia/sem lista")
                continue
            df = pd.DataFrame(registros)
            if df.empty:
                _marcar_diagnostico(fonte_diag, False, 0, "DataFrame vazio")
                continue
            df.insert(0, "Estacao", f"INMET - {cidade}")
            blocos.append(df)
            _marcar_diagnostico(fonte_diag, True, len(df))
            log.info(f"OK: INMET (API tempo real) - {cidade}: {len(df)} registros")
        except Exception as e:
            log.warning(f"Erro ao consultar API de tempo real do INMET para {cidade} ({codigo}): {e}")
            _marcar_diagnostico(fonte_diag, False, 0, str(e))

    if not blocos:
        return pd.DataFrame()
    return pd.concat(blocos, ignore_index=True)

# ── Reserva: ZIP histórico anual, com checagem por hash de conteúdo ──

_inmet_zip_hash_cache = {}
_inmet_zip_url_ativa  = None

def _resolver_url_inmet_zip(sessao):
    global _inmet_zip_url_ativa
    candidatos = [ANO_ATUAL, ANO_ATUAL - 1]
    for ano in candidatos:
        url = URL_INMET_BASE.format(ano=ano)
        try:
            sessao.head(url, timeout=30, allow_redirects=True).raise_for_status()
            if _inmet_zip_url_ativa != url:
                log.info(f"Usando ZIP do INMET (reserva): {ano}")
            _inmet_zip_url_ativa = url
            return url
        except Exception:
            log.warning(f"ZIP do INMET para {ano} indisponível, tentando outro ano...")
    raise RuntimeError("Nenhum ZIP do INMET disponível (ano atual nem anterior).")

def coletar_inmet_zip_reserva(forcar=False):
    """
    Caminho de reserva: baixa o ZIP histórico anual e só reprocessa se o
    CONTEÚDO mudou (hash SHA-256). Só é chamado quando a API de tempo
    real falha para todas as estações.
    """
    import hashlib

    try:
        url = _resolver_url_inmet_zip(sessao_http)
    except Exception as e:
        log.error(f"Erro ao resolver URL do ZIP do INMET: {e}")
        return pd.DataFrame()

    log.info("Baixando ZIP do INMET (reserva) para checagem...")
    try:
        resposta = sessao_http.get(url, timeout=180)
        resposta.raise_for_status()
        conteudo = resposta.content
    except Exception as e:
        log.error(f"Erro ao baixar ZIP do INMET (reserva): {e}")
        return pd.DataFrame()

    hash_atual    = hashlib.sha256(conteudo).hexdigest()
    hash_anterior = _inmet_zip_hash_cache.get(url)

    if not forcar and hash_anterior == hash_atual:
        log.info("INMET (reserva): conteúdo do ZIP idêntico ao da última coleta.")
        return pd.DataFrame()

    try:
        zip_file = zipfile.ZipFile(io.BytesIO(conteudo))
        arquivos = zip_file.namelist()
        dados = []
        for codigo, cidade in ESTACOES.items():
            for arq in arquivos:
                if codigo in arq:
                    try:
                        df = pd.read_csv(
                            zip_file.open(arq),
                            sep=";", encoding="latin1",
                            skiprows=8, low_memory=False,
                        )
                        df.insert(0, "Estacao", f"INMET - {cidade}")
                        dados.append(df)
                        log.info(f"OK: INMET (reserva/ZIP) - {cidade}")
                    except Exception as e:
                        log.error(f"Erro ao processar estação {cidade} (reserva/ZIP): {e}")

        if not dados:
            return pd.DataFrame()

        _inmet_zip_hash_cache[url] = hash_atual
        return pd.concat(dados, ignore_index=True)
    except Exception as e:
        log.error(f"Erro ao processar ZIP do INMET (reserva): {e}")
        return pd.DataFrame()

def coletar_inmet(forcar=False):
    """
    Ponto de entrada único usado por montar_tabela(). Tenta a API de
    tempo real primeiro; se ela não devolver nada, cai para o ZIP.
    Retorna: (DataFrame, houve_atualizacao: bool)
    """
    df_api = coletar_inmet_api()
    if not df_api.empty:
        _marcar_diagnostico("INMET (fonte usada)", True, len(df_api), "API de tempo real")
        return df_api, True

    log.warning("API de tempo real do INMET não retornou dados para nenhuma estação; "
                "usando ZIP histórico como reserva.")
    df_zip = coletar_inmet_zip_reserva(forcar=forcar)
    if not df_zip.empty:
        _marcar_diagnostico("INMET (fonte usada)", True, len(df_zip), "ZIP histórico (reserva)")
    else:
        _marcar_diagnostico("INMET (fonte usada)", False, 0, "API e ZIP falharam/sem novidade")
    return df_zip, (not df_zip.empty)

def encontrar_coluna(colunas, *chaves):
    for col in colunas:
        nome = str(col).upper()
        if all(chave.upper() in nome for chave in chaves):
            return col
    return None

# ==========================================================
# ESTADO COMPARTILHADO
# ==========================================================

tabela             = pd.DataFrame()
tabela_lock        = threading.Lock()
ultima_atualizacao = None
_ultimo_bloco_inmet = pd.DataFrame()

# ==========================================================
# MONTAR TABELA UNIFICADA
# ==========================================================

def montar_tabela(forcar_inmet=False):
    """
    forcar_inmet: repassado ao caminho de reserva (ZIP anual); ignora o
    cache de hash. Sem efeito quando a API de tempo real responde.
    """
    global _ultimo_bloco_inmet

    def _unir(lista):
        lista = [d for d in lista if not d.empty]
        if not lista:
            return pd.DataFrame()
        t = pd.concat(lista, ignore_index=True)
        return t[["Estacao"] + [c for c in t.columns if c != "Estacao"]]

    # 1) Fontes rápidas primeiro (planilhas e INMET)
    df_estacao    = coletar_estacao_meteorologica()
    df_comunidade = coletar_dados_comunidade()

    df_inmet_novo, inmet_mudou = coletar_inmet(forcar=forcar_inmet)
    if inmet_mudou and not df_inmet_novo.empty:
        _ultimo_bloco_inmet = df_inmet_novo
    else:
        log.info("INMET: usando o último bloco de dados válido dessa fonte (nenhuma novidade neste ciclo).")
    df_inmet = _ultimo_bloco_inmet

    # Publica já uma tabela parcial, se o site ainda estiver vazio: assim a
    # página abre sem esperar o Open-Meteo (que pode demorar por causa do 429).
    global tabela, ultima_atualizacao
    parcial = _unir([df_estacao, df_comunidade, df_inmet])
    with tabela_lock:
        if tabela.empty and not parcial.empty:
            tabela = parcial
            ultima_atualizacao = datetime.now()
            log.info(f"Tabela parcial publicada ({len(parcial)} registros), sem esperar o Open-Meteo.")

    # 2) Open-Meteo por último (lento quando há 429)
    df_hora = coletar_om_horario()
    df_prev = coletar_om_diario()

    return _unir([df_hora, df_prev, df_estacao, df_comunidade, df_inmet])

# ==========================================================
# GOOGLE SHEETS — abas de dados
# ==========================================================

_hash_abas_enviadas = {}

def _hash_dataframe(df):
    return pd.util.hash_pandas_object(df.fillna("—").astype(str)).sum()

def _escrever_aba_com_retry(sh, nome_aba, dados, tentativas=3, pular_dedup=False):
    """
    Reescreve uma aba inteira. Encolhe a grade antes de limpar (libera células
    do limite de 10 milhões da planilha) e escreve em blocos para não passar
    do limite de tamanho de cada requisição.
    """
    import gspread
    from gspread.utils import rowcol_to_a1

    novo_hash = _hash_dataframe(dados)
    if not pular_dedup and _hash_abas_enviadas.get(nome_aba) == novo_hash:
        log.info(f"Aba '{nome_aba}' sem mudanças; pulando escrita no Sheets.")
        return

    dados_str = dados.fillna("—").astype(str)
    linhas    = [dados_str.columns.tolist()] + dados_str.values.tolist()
    n_lin, n_col = len(linhas), len(dados_str.columns)

    for tentativa in range(1, tentativas + 1):
        try:
            try:
                ws = sh.worksheet(nome_aba)
                # Encolhe a grade ANTES de limpar: libera células do limite de 10 mi
                ws.resize(rows=n_lin + 10, cols=n_col)
                ws.clear()
            except gspread.exceptions.WorksheetNotFound:
                ws = sh.add_worksheet(title=nome_aba, rows=n_lin + 10, cols=n_col)

            for i in range(0, n_lin, SHEETS_TAMANHO_BLOCO):
                ws.update(values=linhas[i:i + SHEETS_TAMANHO_BLOCO],
                          range_name=rowcol_to_a1(i + 1, 1))
            _hash_abas_enviadas[nome_aba] = novo_hash
            log.info(f"Aba '{nome_aba}' escrita: {n_lin - 1} linhas.")
            return
        except gspread.exceptions.APIError:
            espera = 5 * tentativa
            log.exception(f"Erro do Sheets na aba '{nome_aba}' (tentativa {tentativa}/{tentativas}); "
                          f"aguardando {espera}s...")
            time.sleep(espera)
        except Exception:
            log.exception(f"Erro inesperado ao escrever aba '{nome_aba}'")
            return
    log.error(f"Falha ao escrever aba '{nome_aba}' após {tentativas} tentativas.")

# ==========================================================
# HISTÓRICOS (alimentam os gráficos de comparação e do INMET)
# ==========================================================
# INMET: baixa o ZIP anual no máximo 1x a cada 24 h, em thread própria,
# e guarda só os resumos diários por estação (pequeno).
# Open-Meteo: 1 chamada leve a cada 6 h, resumida por dia.

_historico_inmet    = {}     # cidade -> DataFrame[data, tmed, umid, vento, chuva, rad]
_historico_hora     = None
_historico_rodando  = False
_historico_lock     = threading.Lock()

def _classificar_coluna_inmet(nome):
    """Diz qual variável do ZIP histórico do INMET é uma coluna (ou None)."""
    u = str(nome).upper()
    if u.startswith("DATA"):
        return "data"
    if "TEMPERATURA DO AR" in u and "BULBO" in u:
        return "tmed"
    if "UMIDADE RELATIVA DO AR" in u:
        return "umid"
    if "VENTO" in u and "VELOCIDADE" in u:
        return "vento"
    if u.startswith("PRECIPITA"):
        return "chuva"
    if u.startswith("RADIA"):
        return "rad"
    return None

def _atualizar_historico_inmet():
    """
    Guarda, por estação e por dia: temperatura média, umidade média, vento
    médio (km/h), chuva total (mm) e radiação total (MJ/m²).
    """
    global _historico_hora, _historico_rodando
    with _historico_lock:
        if _historico_rodando:
            return
        if _historico_hora and datetime.now() - _historico_hora < timedelta(hours=24):
            return
        _historico_rodando = True
    try:
        log.info("Atualizando histórico do INMET (médias diárias)...")
        url = _resolver_url_inmet_zip(sessao_http)
        resp = sessao_http.get(url, timeout=180)
        resp.raise_for_status()
        zf = zipfile.ZipFile(io.BytesIO(resp.content))
        del resp
        novo = {}
        for codigo, cidade in ESTACOES.items():
            for arq in zf.namelist():
                if codigo not in arq:
                    continue
                df = pd.read_csv(
                    zf.open(arq), sep=";", encoding="latin1", skiprows=8, decimal=",",
                    usecols=lambda c: _classificar_coluna_inmet(c) is not None,
                    low_memory=False,
                )
                cols = {}
                for c in df.columns:
                    cols.setdefault(_classificar_coluna_inmet(c), c)
                if "data" not in cols or "tmed" not in cols:
                    continue
                g = pd.DataFrame({
                    "data": pd.to_datetime(df[cols["data"]], errors="coerce").dt.normalize()
                })
                for k in ("tmed", "umid", "vento", "chuva", "rad"):
                    if k in cols:
                        v = pd.to_numeric(df[cols[k]], errors="coerce")
                        g[k] = v.where(v > -9000)          # -9999 = sem medição
                g = g.dropna(subset=["data"])
                grp, cnt = g.groupby("data"), g.groupby("data").count()
                res = pd.DataFrame(index=cnt.index)
                res["tmed"] = grp["tmed"].mean().where(cnt["tmed"] >= 12)
                for k, fator in (("umid", 1.0), ("vento", 3.6)):   # vento: m/s -> km/h
                    if k in g:
                        res[k] = (grp[k].mean() * fator).where(cnt[k] >= 12)
                if "chuva" in g:
                    res["chuva"] = grp["chuva"].sum(min_count=1).where(cnt["chuva"] >= 12)
                if "rad" in g:                                     # kJ/m² -> MJ/m²
                    res["rad"] = (grp["rad"].apply(lambda x: x.clip(lower=0).sum(min_count=1)) / 1000
                                  ).where(cnt["rad"] >= 12)
                res = res.dropna(subset=["tmed"]).reset_index()
                if not res.empty:
                    novo[cidade] = res
                break
        if novo:
            with _historico_lock:
                _historico_inmet.clear()
                _historico_inmet.update(novo)
                _historico_hora = datetime.now()
            _marcar_diagnostico("INMET histórico (gráficos)", True,
                                sum(len(v) for v in novo.values()), "médias diárias")
            log.info("OK: histórico do INMET atualizado.")
        else:
            raise RuntimeError("nenhuma estação com temperatura encontrada no ZIP")
    except Exception as e:
        log.error(f"Erro ao atualizar histórico do INMET: {e}")
        _marcar_diagnostico("INMET histórico (gráficos)", False, 0, str(e))
        with _historico_lock:                              # tenta de novo em ~6 h
            _historico_hora = datetime.now() - timedelta(hours=18)
    finally:
        with _historico_lock:
            _historico_rodando = False

_om_historico      = pd.DataFrame()
_om_hist_hora      = None
_om_hist_lock      = threading.Lock()

def _atualizar_om_historico():
    global _om_historico, _om_hist_hora
    with _om_hist_lock:
        if _om_hist_hora and datetime.now() - _om_hist_hora < timedelta(hours=6):
            return
    url = (
        f"https://api.open-meteo.com/v1/forecast?"
        f"latitude={LATITUDE}&longitude={LONGITUDE}"
        f"&hourly=temperature_2m,relative_humidity_2m,wind_speed_10m,"
        f"precipitation,shortwave_radiation"
        f"&past_days=30&forecast_days=1&timezone=America/Sao_Paulo"
    )
    try:
        h = _get_open_meteo(url)["hourly"]
        d = pd.DataFrame({
            "data":  pd.to_datetime(h["time"]).normalize(),
            "tmed":  h["temperature_2m"],
            "umid":  h["relative_humidity_2m"],
            "vento": h["wind_speed_10m"],
            "chuva": h["precipitation"],
            "rad":   h["shortwave_radiation"],
        })
        for k in ("tmed", "umid", "vento", "chuva", "rad"):
            d[k] = pd.to_numeric(d[k], errors="coerce")
        grp = d.groupby("data")
        res = pd.DataFrame({
            "tmed":  grp["tmed"].mean(),
            "umid":  grp["umid"].mean(),
            "vento": grp["vento"].mean(),
            "chuva": grp["chuva"].sum(min_count=1),
            "rad":   grp["rad"].sum(min_count=1) * 0.0036,     # W/m² por hora -> MJ/m²
        })
        with _om_hist_lock:
            _om_historico = res
            _om_hist_hora = datetime.now()
        _marcar_diagnostico("Open-Meteo histórico (30 dias)", True, len(res))
        log.info(f"OK: Open-Meteo histórico de {len(res)} dias.")
    except Exception as e:
        log.error(f"Erro ao buscar Open-Meteo histórico: {e}")
        _marcar_diagnostico("Open-Meteo histórico (30 dias)", False, 0, str(e))
        with _om_hist_lock:                                # tenta de novo em ~1 h
            _om_hist_hora = datetime.now() - timedelta(hours=5)

# ==========================================================
# ESTAÇÃO METEOROLÓGICA — resumos diário e horário (p/ gráficos)
# ==========================================================

_cache_estacao = {"stamp": None, "res": (None, {}, {}, None)}

def _preparar_estacao(e):
    """
    Limpa as leituras da Estação Meteorológica (1 por minuto). Reconhece
    as colunas pelo nome (sem acento/maiúscula). Devolve (g, tem_hora) com
    colunas data, h (hora) e as variáveis encontradas, ou None.
    """
    norm = {c: _normalizar_texto(c) for c in e.columns}

    def achar(tem, sem=()):
        for c, n in norm.items():
            if any(t in n for t in tem) and not any(x in n for x in sem):
                return c
        return None

    c_data  = achar(("data",))
    c_hora  = achar(("hora",))
    c_temp  = achar(("temperatura",), ("bmp", "max", "min", "orvalho"))
    c_umid  = achar(("umidade",), ("max", "min"))
    c_vento = achar(("vento",), ("direcao", "rajada"))
    c_chuva = achar(("precipita", "chuva", "pluv"))
    c_rad   = achar(("radia",))
    if c_data is None:
        return None

    def num(c):
        return pd.to_numeric(e[c].astype(str).str.replace(",", ".", regex=False), errors="coerce")

    g = pd.DataFrame({"data": _parse_datas(e[c_data]).dt.normalize()})
    g["h"] = e[c_hora].astype(str).str.extract(r"(\d{1,2})")[0] if c_hora else "00"
    if c_temp:
        t = num(c_temp);  g["tmed"] = t.where((t > -20) & (t < 60))
        g["tmin"] = g["tmed"];  g["tmax"] = g["tmed"]      # agregados depois com min/max
    if c_umid:
        u = num(c_umid);  g["umid"] = u.where((u >= 0) & (u <= 105)).clip(upper=100)
    if c_vento:
        v = num(c_vento); v = v.where((v >= 0) & (v < 100))
        g["vento"] = v * 3.6 if "m/s" in norm[c_vento] else v
    if c_chuva:
        r = num(c_chuva); g["chuva"] = r.where((r >= 0) & (r < 50))
    if c_rad and "w/m" in norm[c_rad]:
        w = num(c_rad);   g["rad"] = w.where(w >= 0)          # W/m²
    g = g.dropna(subset=["data"])
    if g.empty:
        return None
    return g, bool(c_hora)

def _estacao_resumos(df):
    """
    Devolve (diario, horario_hoje):
      diario: DataFrame indexado por dia (tmed, umid, vento, chuva, rad em MJ/m²)
              — só dias com leituras em pelo menos 18 horas diferentes.
      horario_hoje: {variável: {"HH:00": valor}} (chuva = soma da hora;
              radiação em W/m², igual ao Open-Meteo).
    Usa a base minuto a minuto (_estacao_completa), não a tabela reduzida.
    Guardado em cache até a tabela mudar.
    """
    stamp = (ultima_atualizacao, len(df), len(_estacao_completa))
    if _cache_estacao["stamp"] == stamp:
        return _cache_estacao["res"]
    diario, horario, horario_ref, dia_ref = None, {}, {}, None
    try:
        e = _estacao_completa.dropna(axis=1, how="all")
        prep = _preparar_estacao(e) if not e.empty else None
        if prep is not None:
            g, tem_hora = prep

            # ── diário ──
            grp = g.groupby("data")
            horas = grp["h"].nunique()
            res = pd.DataFrame(index=horas.index)
            for k in ("tmed", "umid", "vento"):
                if k in g:
                    res[k] = grp[k].mean()
            if "tmin" in g:
                res["tmin"] = grp["tmin"].min()
                res["tmax"] = grp["tmax"].max()
            if "chuva" in g:
                res["chuva"] = grp["chuva"].sum(min_count=1)
            if "rad" in g:
                res["rad"] = grp["rad"].mean() * 0.0864        # W/m² médio -> MJ/m² no dia
            diario = res[horas >= (18 if tem_hora else 1)].dropna(how="all")

            # ── hora a hora: hoje e o dia mais recente com leituras ──
            def por_hora(gx):
                saida = {}
                if not tem_hora or gx.empty:
                    return saida
                gx = gx.assign(hn=pd.to_numeric(gx["h"], errors="coerce")).dropna(subset=["hn"])
                gx = gx[(gx["hn"] >= 0) & (gx["hn"] <= 23)]
                gp = gx.groupby(gx["hn"].astype(int))
                for k in ("tmed", "tmin", "tmax", "umid", "vento", "rad", "chuva"):
                    if k in gx:
                        if k == "chuva":
                            s_ = gp[k].sum(min_count=1)
                        elif k == "tmin":
                            s_ = gp[k].min()
                        elif k == "tmax":
                            s_ = gp[k].max()
                        else:
                            s_ = gp[k].mean()
                        saida[k] = {f"{int(h):02d}:00": float(v) for h, v in s_.items() if pd.notna(v)}
                return saida

            hoje_ts = pd.Timestamp(date.today())
            horario = por_hora(g[g["data"] == hoje_ts])
            if tem_hora and "tmed" in g:
                com = g[g["data"] <= hoje_ts].dropna(subset=["tmed"])
                if not com.empty:
                    dia_ref = com["data"].max()
                    horario_ref = horario if dia_ref == hoje_ts else por_hora(g[g["data"] == dia_ref])
    except Exception as ex:
        log.error(f"Erro ao resumir a Estação Meteorológica: {ex}")
    _cache_estacao["stamp"], _cache_estacao["res"] = stamp, (diario, horario, horario_ref, dia_ref)
    return diario, horario, horario_ref, dia_ref

# ==========================================================
# GRÁFICOS — UMA lista, usada pelo site, pelo PDF e pelo Google Sheets
# ==========================================================
# Cada gráfico é um dict:
#   id, secao, titulo, sufixo (só site/PDF), rotulos, series, un, tip, zero,
#   casas, ty (título do eixo Y), tx (título do eixo X)
# series: lista de (nome, cor, valores[, tracejado]). valores com None = sem
# dado. A lista é SEMPRE a mesma (mesmos gráficos, mesmas séries, mesmo
# número de linhas); só os valores mudam. Isso mantém fixo o layout da aba
# "Gráficos" no Sheets, onde cada gráfico nativo é criado uma única vez.

SEC_OM    = "Open-Meteo — hoje e próximos dias"
SEC_HOJE  = "Hoje, hora a hora — Open-Meteo × Estação Meteorológica"
SEC_COMP  = "Últimos 30 dias — INMET × Open-Meteo × Estação Meteorológica"
SEC_INMET = "INMET — histórico das estações"
SEC_EST   = "Estação Meteorológica — temperatura média, mínima e máxima"
SEC_ENE   = "Estação Meteorológica — energia (bateria e painel solar)"
ORDEM_SECOES = [SEC_OM, SEC_HOJE, SEC_EST, SEC_ENE, SEC_COMP, SEC_INMET]

INMET_COMPARACAO = "Cachoeira do Sul"     # estação do INMET usada na comparação de 30 dias

_HORAS = [f"{h:02d}:00" for h in range(24)]

_CORES_INMET = {
    "Cachoeira do Sul":         "#2E7D32",
    "Santa Maria Automática":   "#F9A825",
    "Santa Maria Convencional": "#AD1457",
}

# Gráficos hora a hora de hoje (Open-Meteo) além da temperatura:
# (id, coluna, título, cor, unidade eixo, unidade tooltip, eixo em 0, casas, título Y)
GRAFICOS_HORARIOS = [
    ("om_umid",  "Umidade (%RH)",         "Umidade relativa hoje (hora a hora) — Open-Meteo",
     "#00897B", "%", "%", False, 0, "Umidade (%)"),
    ("om_vento", "Vento (km/h)",          "Velocidade do vento hoje (hora a hora) — Open-Meteo",
     "#6D4C41", "", " km/h", True, 0, "Vento (km/h)"),
    ("om_rad",   "Radiação Solar (W/m²)", "Radiação solar hoje (hora a hora) — Open-Meteo",
     "#F9A825", "", " W/m²", True, 0, "Radiação (W/m²)"),
    ("om_chuva", "Precip. (mm)",          "Chuva hoje (hora a hora) — Open-Meteo",
     "#3949AB", "", " mm", True, 1, "Chuva (mm)"),
]

# Comparação de HOJE, hora a hora: Open-Meteo × Estação Meteorológica
# (coluna Open-Meteo, chave da estação, título, un, tip, zero, casas, título Y)
COMPARACAO_HOJE = [
    ("Temperatura (°C)",      "tmed",  "Temperatura hoje: Open-Meteo × Estação",     "°", "°C",    False, 0, "Temperatura (°C)"),
    ("Umidade (%RH)",         "umid",  "Umidade hoje: Open-Meteo × Estação",         "%", "%",     False, 0, "Umidade (%)"),
    ("Vento (km/h)",          "vento", "Vento hoje: Open-Meteo × Estação",           "",  " km/h", True,  0, "Vento (km/h)"),
    ("Precip. (mm)",          "chuva", "Chuva hoje (por hora): Open-Meteo × Estação","",  " mm",   True,  1, "Chuva (mm)"),
    ("Radiação Solar (W/m²)", "rad",   "Radiação hoje: Open-Meteo × Estação",        "",  " W/m²", True,  0, "Radiação (W/m²)"),
]

# Comparação dos últimos 30 dias (resumo diário)
# (chave, título, unidade no eixo, unidade no tooltip, eixo em 0, casas, título Y)
VARIAVEIS_COMPARACAO = [
    ("tmed",  "Temperatura média diária",       "°", "°C",     False, 0, "Temperatura (°C)"),
    ("umid",  "Umidade relativa média diária",  "%", "%",      False, 0, "Umidade (%)"),
    ("vento", "Velocidade média do vento",      "",  " km/h",  True,  0, "Vento (km/h)"),
    ("chuva", "Chuva total do dia",             "",  " mm",    True,  1, "Chuva (mm)"),
    ("rad",   "Radiação solar total do dia",    "",  " MJ/m²", True,  0, "Radiação (MJ/m²)"),
]

def _dados_graficos(df):
    """Extrai da tabela unificada os dois blocos numéricos do Open-Meteo (hoje e semana)."""
    linhas_hora, linhas_dia = [], []
    if df.empty or "Estacao" not in df.columns:
        return linhas_hora, linhas_dia

    df_h = df[df["Estacao"] == "Open-Meteo – Hoje (horário)"].copy()
    if not df_h.empty and "Temperatura (°C)" in df_h.columns:
        df_h["_temp"] = pd.to_numeric(df_h["Temperatura (°C)"], errors="coerce")
        df_h = df_h.dropna(subset=["_temp"]).sort_values("Hora")
        linhas_hora = [[str(r["Hora"])[:5], float(r["_temp"])] for _, r in df_h.iterrows()]

    df_d = df[df["Estacao"] == "Open-Meteo – Previsão (diária)"].copy()
    if not df_d.empty and "Temp. Máx (°C)" in df_d.columns:
        df_d["_max"] = pd.to_numeric(df_d["Temp. Máx (°C)"], errors="coerce")
        df_d["_min"] = pd.to_numeric(df_d["Temp. Mín (°C)"], errors="coerce")
        df_d = df_d.dropna(subset=["_max", "_min"]).sort_values("Data").head(7)
        linhas_dia = [[str(r["Data"]), float(r["_max"]), float(r["_min"])] for _, r in df_d.iterrows()]

    return linhas_hora, linhas_dia

def _serie_horaria(df, coluna):
    """Lista [[hora, valor], ...] de uma coluna do Open-Meteo horário."""
    if df.empty or "Estacao" not in df.columns:
        return []
    df_h = df[df["Estacao"] == "Open-Meteo – Hoje (horário)"]
    if df_h.empty or coluna not in df_h.columns:
        return []
    v = pd.to_numeric(df_h[coluna], errors="coerce")
    d = df_h.assign(_v=v).dropna(subset=["_v"]).sort_values("Hora")
    return [[str(h)[:5], float(x)] for h, x in zip(d["Hora"], d["_v"])]

def _g(id_, secao, titulo, rot, series, un="", tip="", zero=False, casas=0,
       ty="", tx="Hora", sufixo=""):
    return {"id": id_, "secao": secao, "titulo": titulo, "sufixo": sufixo,
            "rotulos": rot, "series": series, "un": un, "tip": tip,
            "zero": zero, "casas": casas, "ty": ty, "tx": tx}

def _montar_graficos(df):
    """Monta TODOS os gráficos. Devolve {"graficos": [...], "notas": {seção: [html]}}."""
    import numpy as np

    graficos, notas = [], {s: [] for s in ORDEM_SECOES}

    def v24(mapa):
        return [mapa.get(h) for h in _HORAS]

    # ── 1. Open-Meteo: hoje e semana ───────────────────────────────
    horas, dias = _dados_graficos(df)
    graficos.append(_g(
        "om_temp_hoje", SEC_OM, "Temperatura hoje (hora a hora) — Open-Meteo", _HORAS,
        [("Temperatura (°C)", "#1565C0", v24(dict(horas)))], "°", "°C", False, 0, "Temperatura (°C)"))

    falta = 7 - len(dias)
    graficos.append(_g(
        "om_semana", SEC_OM, "Máxima e mínima da semana — Open-Meteo",
        [r[0][5:] for r in dias] + [""] * falta,
        [("Máx (°C)", "#E53935", [r[1] for r in dias] + [None] * falta),
         ("Mín (°C)", "#1E88E5", [r[2] for r in dias] + [None] * falta)],
        "°", "°C", False, 0, "Temperatura (°C)", tx="Data"))

    for id_, coluna, titulo, cor, un, tip, zero, casas, ty in GRAFICOS_HORARIOS:
        mapa = dict(_serie_horaria(df, coluna))
        sufixo = ""
        if coluna == "Precip. (mm)" and mapa:   # total do dia, mesmo que seja 0
            sufixo = f" — total do dia: {sum(mapa.values()):.1f} mm".replace(".", ",")
        graficos.append(_g(id_, SEC_OM, titulo, _HORAS, [(coluna, cor, v24(mapa))],
                           un, tip, zero, casas, ty, sufixo=sufixo))

    # ── 2. Hoje, hora a hora: Open-Meteo × Estação ────────────────
    est_dia, est_hora, est_hora_ref, est_dia_ref = _estacao_resumos(df)
    for col_om, chave, titulo, un, tip, zero, casas, ty in COMPARACAO_HOJE:
        mapa_om = dict(_serie_horaria(df, col_om))
        graficos.append(_g(
            f"hoje_{chave}", SEC_HOJE, titulo, _HORAS,
            [("Open-Meteo", "#1565C0", v24(mapa_om)),
             ("Estação Meteorológica", "#E65100", v24(est_hora.get(chave, {})))],
            un, tip, zero, casas, ty))
    if not est_hora:
        notas[SEC_HOJE].append("<strong>Estação Meteorológica</strong>: sem leituras de hoje "
                               "(a linha entra sozinha quando houver dados)")
    else:
        notas[SEC_HOJE].append("Estação: média por hora das leituras (chuva = soma da hora); "
                               "Open-Meteo: valor horário do modelo")

    # ── 3. Últimos 30 dias: INMET × Open-Meteo × Estação ──────────
    dias30 = pd.date_range(end=pd.Timestamp(date.today()), periods=30)
    rot30  = [d.strftime("%d/%m") for d in dias30]
    with _historico_lock:
        d_inmet = _historico_inmet.get(INMET_COMPARACAO)
        inmet = None if d_inmet is None else d_inmet.set_index("data")
    with _om_hist_lock:
        om = _om_historico.copy()
    fontes = [
        (f"INMET {INMET_COMPARACAO}", "#2E7D32", inmet),
        ("Open-Meteo",                "#1565C0", om),
        ("Estação Meteorológica",     "#E65100", est_dia),
    ]
    usados = set()
    for chave, titulo, un, tip, zero, casas, ty in VARIAVEIS_COMPARACAO:
        series = []
        for nome, cor, d in fontes:
            if d is None or d.empty or chave not in d.columns:
                vals = [None] * 30
            else:
                vals = [None if pd.isna(v) else float(v) for v in d[chave].reindex(dias30)]
            if any(v is not None for v in vals):
                usados.add(nome)
            series.append((nome, cor, vals))
        graficos.append(_g(f"comp30_{chave}", SEC_COMP, f"{titulo} — últimos 30 dias", rot30,
                           series, un, tip, zero, casas, ty, tx="Dia"))
    for nome, _, _d in fontes:
        if nome not in usados:
            notas[SEC_COMP].append(f"<strong>{nome}</strong>: sem dados nos últimos 30 dias "
                                   f"(entra no gráfico automaticamente quando houver)")
    if est_dia is not None and not est_dia.empty:
        n_dias = int(est_dia.reindex(dias30).notna().any(axis=1).sum())
        notas[SEC_COMP].append(f"<strong>Estação Meteorológica</strong>: {n_dias} de 30 dias com dados "
                               f"(só dias com leituras em 18 h ou mais)")
    notas[SEC_COMP].append("INMET vem do histórico oficial e costuma ter 1–3 semanas de atraso")

    # ── 4. INMET: 60 dias com tendência + média mensal ────────────
    with _historico_lock:
        dados = {c: d.copy() for c, d in _historico_inmet.items()}
    ultimo = max((d["data"].max() for d in dados.values()), default=pd.Timestamp(date.today()))
    dias60 = pd.date_range(ultimo - pd.Timedelta(days=59), ultimo)
    rot60  = [d.strftime("%d/%m") for d in dias60]
    series, tendencias, resumo = [], [], []
    for cidade in ESTACOES.values():
        cor = _CORES_INMET.get(cidade, "#555")
        d = dados.get(cidade)
        if d is None:
            series.append((cidade, cor, [None] * 60))
            continue
        vals = [None if pd.isna(v) else float(v) for v in d.set_index("data")["tmed"].reindex(dias60)]
        series.append((cidade, cor, vals))
        idx = [i for i, v in enumerate(vals) if v is not None]
        if len(idx) >= 3:
            a, b = np.polyfit(idx, [vals[i] for i in idx], 1)
            tendencias.append(("", cor, [a * i + b for i in range(len(vals))], True))
            media = float(np.mean([vals[i] for i in idx]))
            resumo.append(f"<strong>{cidade}</strong>: média {media:.1f}°C, tendência {a:+.2f}°C/dia")
    graficos.append(_g("inmet_60d", SEC_INMET, "Temperatura média diária — INMET (60 dias)", rot60,
                       series + tendencias, "°", "°C", False, 0, "Temperatura (°C)", tx="Dia",
                       sufixo=", tracejado = tendência"))
    if resumo:
        notas[SEC_INMET].append(" &nbsp;|&nbsp; ".join(resumo).replace(".", ","))

    ano = int(ultimo.year)
    meses = [pd.Period(f"{ano}-{k:02d}", "M") for k in range(1, 13)]
    series_m = []
    for cidade in ESTACOES.values():
        d = dados.get(cidade)
        if d is None:
            series_m.append((cidade, _CORES_INMET.get(cidade, "#555"), [None] * 12))
            continue
        m = d.groupby(d["data"].dt.to_period("M"))["tmed"].mean()
        series_m.append((cidade, _CORES_INMET.get(cidade, "#555"),
                         [float(m[p]) if p in m.index else None for p in meses]))
    graficos.append(_g("inmet_mensal", SEC_INMET, "Temperatura média mensal — INMET",
                       [f"{k:02d}/{str(ano)[2:]}" for k in range(1, 13)], series_m,
                       "°", "°C", False, 0, "Temperatura (°C)", tx="Mês"))

    # ── 5. Estação: temperatura média, mínima e máxima (só a estação) ──
    # Fica no FIM da lista de propósito: não desloca os gráficos já criados no Sheets.
    def serie30(chave):
        if est_dia is None or est_dia.empty or chave not in est_dia.columns:
            return [None] * 30
        return [None if pd.isna(v) else float(v) for v in est_dia[chave].reindex(dias30)]

    graficos.append(_g(
        "est_temp_hoje", SEC_EST, "Temperatura hora a hora no dia mais recente: média, mínima e máxima — Estação", _HORAS,
        [("Média (°C)",  "#2E7D32", v24(est_hora_ref.get("tmed", {}))),
         ("Mínima (°C)", "#1E88E5", v24(est_hora_ref.get("tmin", {}))),
         ("Máxima (°C)", "#E53935", v24(est_hora_ref.get("tmax", {})))],
        "°", "°C", False, 0, "Temperatura (°C)",
        sufixo=(f" — {est_dia_ref.strftime('%d/%m')}" if est_dia_ref is not None else "")))
    if est_dia_ref is not None and est_dia_ref != pd.Timestamp(date.today()):
        notas[SEC_EST].append(f"Sem leituras de hoje; o gráfico hora a hora mostra o dia mais recente "
                              f"com dados ({est_dia_ref.strftime('%d/%m/%Y')})")
    graficos.append(_g(
        "est_temp_30d", SEC_EST, "Temperatura diária: média, mínima e máxima — Estação (30 dias)", rot30,
        [("Média (°C)",  "#2E7D32", serie30("tmed")),
         ("Mínima (°C)", "#1E88E5", serie30("tmin")),
         ("Máxima (°C)", "#E53935", serie30("tmax"))],
        "°", "°C", False, 0, "Temperatura (°C)", tx="Dia"))
    notas[SEC_EST].append("Calculado sobre as leituras minuto a minuto da Estação "
                          "(dias com leituras em 18 h ou mais)")

    # ── 6. Estação: energia (bateria e painel solar), a partir da tabela horária ──
    ene = pd.DataFrame()
    if not df.empty and "Estacao" in df.columns:
        e = df[df["Estacao"] == "Estação Meteorológica"]
        if not e.empty and "Data" in e.columns and "Hora" in e.columns:
            ene = pd.DataFrame({
                "data": _parse_datas(e["Data"]).dt.normalize(),
                "h": pd.to_numeric(e["Hora"].astype(str).str.extract(r"(\d{1,2})")[0], errors="coerce"),
            })
            for nome in COLUNAS_ENERGIA:
                if nome in e.columns:
                    ene[nome] = pd.to_numeric(e[nome].astype(str).str.replace(",", ".", regex=False),
                                              errors="coerce")
                else:
                    ene[nome] = float("nan")
            ene = ene.dropna(subset=["data", "h"])
    hoje_ts = pd.Timestamp(date.today())

    # Dia mostrado: hoje; se a estação não tem leitura de hoje, o dia mais
    # recente que tenha dados de energia.
    dia_ref = hoje_ts
    if not ene.empty:
        com_dado = ene.dropna(subset=COLUNAS_ENERGIA, how="all")
        com_dado = com_dado[com_dado["data"] <= hoje_ts]
        if not com_dado.empty:
            dia_ref = com_dado["data"].max()

    def energia_hoje(nome):
        if ene.empty:
            return {}
        x = ene[ene["data"] == dia_ref].dropna(subset=[nome])
        return {f"{int(h):02d}:00": float(v) for h, v in zip(x["h"], x[nome]) if 0 <= h <= 23}

    def energia_30d(nome, funcao):
        if ene.empty:
            return [None] * 30
        r = getattr(ene.dropna(subset=[nome]).groupby("data")[nome], funcao)()
        return [None if pd.isna(v) else float(v) for v in r.reindex(dias30)]

    # Um único gráfico com todas as variáveis de energia (hoje, hora a hora).
    # As unidades são diferentes (%, V, Wh) e dividem o mesmo eixo; o nome de
    # cada série na legenda traz a unidade.
    graficos.append(_g(
        "ene_hoje", SEC_ENE, "Energia no dia mais recente (hora a hora): bateria e painel solar — Estação", _HORAS,
        [("Bateria Carga (%)",                  "#2E7D32", v24(energia_hoje("Bateria Carga (%)"))),
         ("Bateria Tensão (V)",                 "#6A1B9A", v24(energia_hoje("Bateria Tensão (V)"))),
         ("Bateria Energia Armazenada (Wh)",    "#1565C0", v24(energia_hoje("Bateria Energia Armazenada (Wh)"))),
         ("Painel Gerada na Hora (Wh)",         "#F9A825", v24(energia_hoje("Painel Energia Gerada na Hora (Wh)"))),
         ("Painel Gerada no Dia (Wh)",          "#E53935", v24(energia_hoje("Painel Energia Gerada no Dia (Wh)")))],
        "", "", True, 0, "Valor (unidade na legenda)",
        sufixo=f" — {dia_ref.strftime('%d/%m')}"))
    if not ene.empty and dia_ref != hoje_ts:
        notas[SEC_ENE].append(f"A estação não tem leituras de hoje; mostrando o dia mais recente "
                              f"com dados ({dia_ref.strftime('%d/%m/%Y')})")
    if not ene.empty and "Energia — origem dos dados" in df.columns:
        origem = df.loc[df["Estacao"] == "Estação Meteorológica", "Energia — origem dos dados"].astype(str)
        if origem.str.contains("Fictício|Misto", regex=True).any():
            notas[SEC_ENE].append("<strong>Atenção</strong>: parte dos dados de energia ainda é "
                                  "<strong>fictícia (simulação)</strong>; os valores reais entram sozinhos "
                                  "quando a planilha da estação tiver as colunas de bateria e painel")

    return {"graficos": graficos, "notas": notas}

_cache_graficos = {"stamp": None, "dados": None}
_cache_graficos_lock = threading.Lock()

def obter_graficos(df):
    """Monta a lista de gráficos 1x por ciclo/atualização de histórico e reaproveita."""
    stamp = (ultima_atualizacao, len(df), _historico_hora, _om_hist_hora)
    with _cache_graficos_lock:
        if _cache_graficos["stamp"] == stamp and _cache_graficos["dados"] is not None:
            return _cache_graficos["dados"]
    dados = _montar_graficos(df)
    with _cache_graficos_lock:
        _cache_graficos["stamp"], _cache_graficos["dados"] = stamp, dados
    return dados

# ==========================================================
# GRÁFICOS — preparo comum (site e PDF)
# ==========================================================

_DIM = (860, 320, 48, 20, 42, 40)       # W, H, L, R, T, B

def _titulo_completo(g):
    return g["titulo"] + g.get("sufixo", "")

def _eh_tracejada(s):
    return len(s) > 3 and bool(s[3])

def _preparar_grafico(g):
    """
    Descarta séries sem nenhum dado e corta rótulos vazios nas pontas.
    Devolve (rotulos, series) ou None se o gráfico não tem dado nenhum.
    """
    series = [s for s in g["series"] if any(v is not None for v in s[2])]
    base = [s for s in series if not _eh_tracejada(s)]
    if not base:
        return None
    n = len(g["rotulos"])
    idx = [i for i in range(n) if any(s[2][i] is not None for s in base)]
    a, b = idx[0], idx[-1] + 1
    rot = g["rotulos"][a:b]
    series = [tuple(s[:2]) + (s[2][a:b],) + tuple(s[3:]) for s in series]
    return rot, series

def _eixo_y(series, zero):
    todos = [v for it in series for v in it[2] if v is not None]
    ymin = 0 if zero else math.floor(min(todos)) - 1
    ymax = math.ceil(max(todos)) + 1
    return ymin, ymax

# ── Estilos para diferenciar séries em gráficos de comparação ──────
# (tracejado SVG/PDF, formato do marcador)
_ESTILOS = [("", "circle"), ("9 3 2 3", "square"), ("2 4", "triangle")]
# (tipo de linha, formato do ponto) no Google Sheets
_SHEETS_ESTILOS = [("SOLID", "CIRCLE"), ("LONG_DASHED_DOTTED", "SQUARE"), ("DOTTED", "TRIANGLE")]

def _estilo_serie(series, it):
    """Estilo da série; só diferencia quando há 2+ séries (comparação)."""
    base = [s for s in series if not _eh_tracejada(s)]
    if len(base) < 2 or _eh_tracejada(it):
        return _ESTILOS[0]
    k = next(i for i, s in enumerate(base) if s is it)
    return _ESTILOS[k % len(_ESTILOS)]

def _marcador_svg(forma, cx, cy, cor, tip):
    t = f"<title>{tip}</title>"
    if forma == "square":
        return f'<rect x="{cx-3:.1f}" y="{cy-3:.1f}" width="6" height="6" fill="{cor}">{t}</rect>'
    if forma == "triangle":
        return (f'<polygon points="{cx:.1f},{cy-4:.1f} {cx-4:.1f},{cy+3:.1f} {cx+4:.1f},{cy+3:.1f}" '
                f'fill="{cor}">{t}</polygon>')
    return f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="3" fill="{cor}">{t}</circle>'

def _segmentos(vals):
    segs, atual = [], []
    for i, v in enumerate(vals):
        if v is None:
            if atual:
                segs.append(atual)
                atual = []
        else:
            atual.append((i, v))
    if atual:
        segs.append(atual)
    return segs

def _posicoes_legenda(series):
    """Posição de cada item da legenda, quebrando em novas linhas quando passa da largura."""
    W, H, L, R, T, B = _DIM
    itens, lx, linha = [], L, 0
    for it in series:
        if not it[0]:
            continue
        if lx > L and lx + 32 + 7 * len(it[0]) > W - R:
            lx, linha = L, linha + 1
        itens.append((it, lx, linha))
        lx += 50 + 7 * len(it[0])
    return itens, linha + 1

def _svg_linha(g):
    """Gráfico de linhas em SVG puro, a partir de um dict da lista de gráficos."""
    prep = _preparar_grafico(g)
    if prep is None:
        return ""
    rotulos, series = prep
    W, H, L, R, T, B = _DIM
    ymin, ymax = _eixo_y(series, g["zero"])
    pw, ph, n = W - L - R, H - T - B, len(rotulos)
    un, tip, casas = g["un"], g["tip"], g["casas"]

    def x(i):
        return L + (pw / 2 if n == 1 else i * pw / (n - 1))

    def y(v):
        return T + ph - (v - ymin) / (ymax - ymin) * ph

    leg, n_leg = _posicoes_legenda(series)
    s = [f'<svg viewBox="0 0 {W} {H + 16 * (n_leg - 1)}" width="100%" role="img" font-family="Arial" font-size="11">',
         f'<text x="{W/2}" y="22" text-anchor="middle" font-size="14" font-weight="bold" fill="#333">'
         f'{_titulo_completo(g)}</text>']
    for k in range(5):
        v = ymin + (ymax - ymin) * k / 4
        yy = y(v)
        s.append(f'<line x1="{L}" y1="{yy:.1f}" x2="{W-R}" y2="{yy:.1f}" stroke="#e0e0e0"/>')
        s.append(f'<text x="{L-6}" y="{yy+4:.1f}" text-anchor="end" fill="#666">{v:.{casas}f}{un}</text>')
    passo = max(1, math.ceil(n / 8))
    for i, r in enumerate(rotulos):
        if i % passo == 0:
            s.append(f'<text x="{x(i):.1f}" y="{H-B+16}" text-anchor="middle" fill="#666">{r}</text>')

    for it in series:
        cor, vals, trac = it[1], it[2], _eh_tracejada(it)
        dash, forma = _estilo_serie(series, it)
        for sg in _segmentos(vals):
            pts = " ".join(f"{x(i):.1f},{y(v):.1f}" for i, v in sg)
            if trac:
                extra = ' stroke-dasharray="6 4"'
            else:
                extra = f' stroke-dasharray="{dash}"' if dash else ""
            s.append(f'<polyline points="{pts}" fill="none" stroke="{cor}" '
                     f'stroke-width="{1.8 if trac else 2.5}"{extra}/>')
        if not trac:
            for i, v in enumerate(vals):
                if v is not None:
                    s.append(_marcador_svg(forma, x(i), y(v), cor,
                                           f'{rotulos[i]}: {v:.{max(casas, 1)}f}{tip}'))

    for it, lx, linha in leg:
        dash, _f = _estilo_serie(series, it)
        da = f' stroke-dasharray="{dash}"' if dash else ""
        yl = H - 12 + 16 * linha
        s.append(f'<line x1="{lx}" y1="{yl}" x2="{lx+22}" y2="{yl}" '
                 f'stroke="{it[1]}" stroke-width="2.5"{da}/>'
                 f'<text x="{lx+27}" y="{yl+3}" fill="#333">{it[0]}</text>')
    s.append("</svg>")
    return "".join(s)

# ==========================================================
# GRÁFICOS NO GOOGLE SHEETS (aba "Gráficos", gráficos nativos)
# ==========================================================
# Layout: gráficos à ESQUERDA (grade de 2 por linha); dados à DIREITA, a
# partir da coluna AE. A coluna AD, linha 1, guarda a marca do layout: se
# for diferente (aba antiga), a aba é recriada uma única vez.

ABA_GRAFICOS        = "Gráficos"
_GRAF_MARCA         = "layout-v4"
_GRAF_MARCA_COL     = 29            # coluna AD (índice 0-based)
_GRAF_COL_INI       = 30            # coluna AE: primeiro bloco de dados
_GRAF_PASSO_LINHAS  = 18            # altura de cada gráfico, em linhas
_GRAF_PASSO_COLUNAS = 8             # segundo gráfico da linha começa na coluna 8

def _layout_sheets(graficos):
    """[(gráfico, coluna_dos_rótulos, séries_sem_tracejado)], coluna_final."""
    col, saida = _GRAF_COL_INI, []
    for g in graficos:
        sers = [s for s in g["series"] if not _eh_tracejada(s)]
        saida.append((g, col, sers))
        col += len(sers) + 2                 # rótulo + séries + 1 coluna de respiro
    return saida, col

def _faixa_grafico(sheet_id, col_ini, col_fim, linhas):
    return {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": linhas,
            "startColumnIndex": col_ini, "endColumnIndex": col_fim}

def _hex_rgb(h):
    h = h.lstrip("#")
    return {"red": int(h[0:2], 16) / 255, "green": int(h[2:4], 16) / 255, "blue": int(h[4:6], 16) / 255}

def _spec_grafico_linha(sheet_id, g, col, sers, posicao):
    """Requisição addChart de um gráfico de linha nativo."""
    linhas = len(g["rotulos"]) + 1
    return {
        "addChart": {
            "chart": {
                "spec": {
                    "title": g["titulo"],
                    "basicChart": {
                        "chartType": "LINE",
                        "legendPosition": "BOTTOM_LEGEND",
                        "headerCount": 1,
                        "axis": [
                            {"position": "BOTTOM_AXIS", "title": g["tx"]},
                            {"position": "LEFT_AXIS", "title": g["ty"]},
                        ],
                        "domains": [{"domain": {"sourceRange": {"sources": [
                            _faixa_grafico(sheet_id, col, col + 1, linhas)]}}}],
                        "series": [
                            {"series": {"sourceRange": {"sources": [
                                _faixa_grafico(sheet_id, col + 1 + j, col + 2 + j, linhas)]}},
                             "targetAxis": "LEFT_AXIS",
                             "color": _hex_rgb(s[1]),
                             **({"lineStyle": {"type": _SHEETS_ESTILOS[j % 3][0], "width": 3},
                                 "pointStyle": {"shape": _SHEETS_ESTILOS[j % 3][1], "size": 6}}
                                if len(sers) > 1 else {})}
                            for j, s in enumerate(sers)
                        ],
                    },
                },
                "position": {"overlayPosition": {
                    "anchorCell": {
                        "sheetId": sheet_id,
                        "rowIndex": (posicao // 2) * _GRAF_PASSO_LINHAS,
                        "columnIndex": (posicao % 2) * _GRAF_PASSO_COLUNAS,
                    },
                    "widthPixels": 620,
                    "heightPixels": 340,
                }},
            }
        }
    }

def _atualizar_aba_graficos(sh, dados):
    """
    Reescreve os dados da aba "Gráficos" (uma única chamada) e cria os
    gráficos nativos que ainda não existem (só os que já têm dados).
    Falhas aqui não derrubam o restante da exportação.
    """
    import gspread
    from gspread.utils import rowcol_to_a1

    graficos = dados["graficos"]
    layout, col_final = _layout_sheets(graficos)
    if not any(any(v is not None for s in sers for v in s[2]) for _, _, sers in layout):
        log.info("Sem dados para os gráficos neste ciclo; aba de gráficos não foi atualizada.")
        return

    try:
        largura  = col_final - _GRAF_MARCA_COL            # inclui a coluna da marca
        altura   = 1 + max(len(g["rotulos"]) for g in graficos)
        linhas_ws = max(200, (len(graficos) // 2 + 1) * _GRAF_PASSO_LINHAS + 5)

        try:
            ws = sh.worksheet(ABA_GRAFICOS)
            if ws.cell(1, _GRAF_MARCA_COL + 1).value != _GRAF_MARCA:
                log.info("Aba 'Gráficos' com layout antigo; recriando.")
                sh.del_worksheet(ws)
                raise gspread.exceptions.WorksheetNotFound
        except gspread.exceptions.WorksheetNotFound:
            ws = sh.add_worksheet(title=ABA_GRAFICOS, rows=linhas_ws, cols=col_final + 2)
        if ws.col_count < col_final + 2 or ws.row_count < linhas_ws:
            ws.resize(rows=max(ws.row_count, linhas_ws), cols=max(ws.col_count, col_final + 2))

        # Matriz única com todos os blocos (marca + dados)
        matriz = [[""] * largura for _ in range(altura)]
        matriz[0][0] = _GRAF_MARCA
        for g, col, sers in layout:
            c = col - _GRAF_MARCA_COL
            matriz[0][c] = g["tx"]
            for j, s in enumerate(sers):
                matriz[0][c + 1 + j] = s[0]
            for i, r in enumerate(g["rotulos"]):
                matriz[i + 1][c] = r
                for j, s in enumerate(sers):
                    v = s[2][i]
                    matriz[i + 1][c + 1 + j] = "" if v is None else float(v)

        # Limpa só a área de dados (à direita), preservando os gráficos
        ws.batch_clear([f"{rowcol_to_a1(1, _GRAF_MARCA_COL + 1)}:{rowcol_to_a1(ws.row_count, ws.col_count)}"])
        ws.update(values=matriz, range_name=rowcol_to_a1(1, _GRAF_MARCA_COL + 1),
                  value_input_option="RAW")   # RAW: rótulos como "14:00" ou "07/10" ficam como texto

        # Cria só os gráficos que ainda não existem e já têm dados
        meta = sh.fetch_sheet_metadata(
            params={"fields": "sheets(properties(title),charts(spec(title)))"})
        existentes = set()
        for aba in meta.get("sheets", []):
            if aba.get("properties", {}).get("title") == ABA_GRAFICOS:
                for ch in aba.get("charts", []):
                    existentes.add(ch.get("spec", {}).get("title", ""))
        novos = []
        for pos, (g, col, sers) in enumerate(layout):
            if g["titulo"] in existentes:
                continue
            if not any(v is not None for s in sers for v in s[2]):
                continue
            novos.append(_spec_grafico_linha(ws.id, g, col, sers, pos))

        if novos:
            sh.batch_update({"requests": novos})
            log.info(f"{len(novos)} gráfico(s) criado(s) na aba 'Gráficos'.")
        else:
            log.info("Aba 'Gráficos' atualizada (gráficos já existentes).")
        _marcar_diagnostico("Gráficos (aba)", True, len(graficos), f"{len(novos)} gráfico(s) criado(s)")

    except Exception as e:
        log.exception("Erro ao montar a aba de gráficos")
        _marcar_diagnostico("Gráficos (aba)", False, 0, str(e))

def exportar_para_sheets(df):
    try:
        import gspread
    except ImportError:
        log.warning("gspread/google-auth não instalados. Verifique o requirements.txt.")
        return

    if not os.path.exists(GSHEETS_CREDENCIAIS):
        log.warning(f"Credenciais não encontradas em {GSHEETS_CREDENCIAIS}. Configure o Secret File no Render.")
        return

    try:
        gc = _obter_cliente_gspread()
        sh = _abrir_planilha(gc)

        if df.empty:
            log.warning("Tabela principal vazia; nada para exportar neste ciclo.")
            return

        # Remove a aba antiga "Diagnóstico" (não é mais usada pelo app).
        try:
            sh.del_worksheet(sh.worksheet("Diagnóstico"))
            log.info("Aba antiga 'Diagnóstico' removida da planilha.")
        except gspread.exceptions.WorksheetNotFound:
            pass
        except Exception as e:
            log.warning(f"Não foi possível remover a aba 'Diagnóstico': {e}")

        # Só as linhas mais recentes de cada fonte, para não estourar o
        # limite de 10 milhões de células da planilha.
        df_todas = df.groupby("Estacao", sort=False, group_keys=False).tail(SHEETS_MAX_LINHAS_TODAS)
        _escrever_aba_com_retry(sh, "Todas", df_todas)

        # Aba com TODOS os gráficos (mesma lista do site e do PDF)
        _atualizar_aba_graficos(sh, obter_graficos(df))

        for fonte in df["Estacao"].unique():
            df_f = df[df["Estacao"] == fonte].tail(SHEETS_MAX_LINHAS_FONTE)
            cols = [c for c in df.columns if df_f[c].notna().any()]
            _escrever_aba_com_retry(sh, fonte[:100], df_f[cols])

        log.info(f"Google Sheets sincronizado: '{GSHEETS_NOME}'")
    except Exception:
        log.exception("Erro ao exportar para Google Sheets")

# ==========================================================
# PDF DOS GRÁFICOS (reportlab, desenhado no servidor)
# ==========================================================

_cache_pdf = {"dados": None, "bytes": None}
_cache_pdf_lock = threading.Lock()

def _garantir_reportlab():
    """
    Se o reportlab não estiver instalado no servidor, tenta instalar sozinho
    (pip) na primeira vez que o PDF é pedido. O ideal continua sendo ter
    'reportlab' no requirements.txt; isto é só uma rede de segurança.
    """
    try:
        import reportlab  # noqa: F401
        return
    except ImportError:
        pass
    log.warning("reportlab não encontrado; tentando instalar automaticamente...")
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--quiet", "--disable-pip-version-check", "reportlab"],
        check=True, timeout=240,
    )
    import importlib
    importlib.invalidate_caches()
    import reportlab  # noqa: F401  (se ainda falhar, o ImportError sobe para a rota)
    log.info("reportlab instalado com sucesso.")

def _desenho_pdf(g, largura):
    """Desenha um gráfico como Drawing do reportlab (mesma geometria do SVG)."""
    from reportlab.graphics.shapes import Circle, Drawing, Line, PolyLine, Polygon, Rect, String
    from reportlab.lib import colors

    prep = _preparar_grafico(g)
    if prep is None:
        return None
    rotulos, series = prep
    W, H, L, R, T, B = _DIM
    ymin, ymax = _eixo_y(series, g["zero"])
    pw, ph, n = W - L - R, H - T - B, len(rotulos)
    un, casas = g["un"], g["casas"]
    cinza, escuro = colors.HexColor("#666666"), colors.HexColor("#333333")

    def x(i):
        return L + (pw / 2 if n == 1 else i * pw / (n - 1))

    def y(v):                                    # eixo Y do PDF é de baixo para cima
        return Hd - (T + ph - (v - ymin) / (ymax - ymin) * ph)

    leg, n_leg = _posicoes_legenda(series)
    Hd = H + 16 * (n_leg - 1)                     # altura extra para as linhas da legenda
    d = Drawing(W, Hd)
    d.add(String(W / 2, Hd - 22, _titulo_completo(g), textAnchor="middle", fontSize=15,
                 fontName="Helvetica-Bold", fillColor=escuro))
    for k in range(5):
        v = ymin + (ymax - ymin) * k / 4
        yy = y(v)
        d.add(Line(L, yy, W - R, yy, strokeColor=colors.HexColor("#E0E0E0"), strokeWidth=1))
        d.add(String(L - 6, yy - 4, f"{v:.{casas}f}{un}", textAnchor="end", fontSize=12,
                     fontName="Helvetica", fillColor=cinza))
    passo = max(1, math.ceil(n / 8))
    for i, r in enumerate(rotulos):
        if i % passo == 0:
            d.add(String(x(i), B - 16, str(r), textAnchor="middle", fontSize=12,
                         fontName="Helvetica", fillColor=cinza))

    for it in series:
        cor, vals, trac = colors.HexColor(it[1]), it[2], _eh_tracejada(it)
        dash, forma = _estilo_serie(series, it)
        for sg in _segmentos(vals):
            if len(sg) < 2:
                continue
            pts = []
            for i, v in sg:
                pts += [x(i), y(v)]
            linha = PolyLine(pts, strokeColor=cor, strokeWidth=1.8 if trac else 2.5)
            if trac:
                linha.strokeDashArray = [6, 4]
            elif dash:
                linha.strokeDashArray = [float(n_) for n_ in dash.split()]
            d.add(linha)
        if not trac:
            for i, v in enumerate(vals):
                if v is None:
                    continue
                cx, cy = x(i), y(v)
                if forma == "square":
                    d.add(Rect(cx - 3, cy - 3, 6, 6, fillColor=cor, strokeColor=cor))
                elif forma == "triangle":
                    d.add(Polygon([cx, cy + 4, cx - 4, cy - 3, cx + 4, cy - 3],
                                  fillColor=cor, strokeColor=cor))
                else:
                    d.add(Circle(cx, cy, 3, fillColor=cor, strokeColor=cor))

    for it, lx, linha in leg:
        dash, _f = _estilo_serie(series, it)
        yl = 12 + 16 * (n_leg - 1 - linha)
        ln = Line(lx, yl, lx + 22, yl, strokeColor=colors.HexColor(it[1]), strokeWidth=2.5)
        if dash:
            ln.strokeDashArray = [float(n_) for n_ in dash.split()]
        d.add(ln)
        d.add(String(lx + 27, yl - 4, it[0], fontSize=12, fontName="Helvetica", fillColor=escuro))

    esc = largura / W
    d.width, d.height = W * esc, Hd * esc
    d.scale(esc, esc)
    return d

def _gerar_pdf_graficos(dados):
    """PDF com todos os gráficos, por seção. Em cache até a lista de gráficos mudar."""
    with _cache_pdf_lock:
        if _cache_pdf["dados"] is dados and _cache_pdf["bytes"]:
            return _cache_pdf["bytes"]

    _garantir_reportlab()
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer

    estilos = getSampleStyleSheet()
    margem = 30
    largura = A4[0] - 2 * margem
    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=margem, rightMargin=margem,
                            topMargin=margem, bottomMargin=margem,
                            title="Clima Unificado — Gráficos")

    agora = (ultima_atualizacao or datetime.now()).strftime("%d/%m/%Y às %H:%M")
    historia = [
        Paragraph("Clima Unificado — Gráficos", estilos["Title"]),
        Paragraph(f"Dados atualizados em {agora}. Fontes: Open-Meteo, INMET e Estação Meteorológica.",
                  estilos["Normal"]),
        Spacer(1, 8),
    ]
    for secao in ORDEM_SECOES:
        desenhos = []
        for g in dados["graficos"]:
            if g["secao"] == secao:
                dr = _desenho_pdf(g, largura)
                if dr is not None:
                    desenhos.append(dr)
        if not desenhos:
            continue
        historia.append(Paragraph(secao, estilos["Heading2"]))
        for nota in dados["notas"].get(secao, []):
            historia.append(Paragraph(re.sub(r"<(?!/?strong>)[^>]+>", "", nota).replace("&nbsp;", " "),
                                      estilos["Italic"]))
        historia.append(Spacer(1, 4))
        for dr in desenhos:
            historia.append(dr)
            historia.append(Spacer(1, 8))
    doc.build(historia)

    pdf = buf.getvalue()
    with _cache_pdf_lock:
        _cache_pdf["dados"], _cache_pdf["bytes"] = dados, pdf
    return pdf

# ==========================================================
# ATUALIZAÇÃO DE DADOS
# ==========================================================

def atualizar_dados(forcar_inmet=False):
    global tabela, ultima_atualizacao
    log.info("Iniciando ciclo de atualização dos dados...")
    nova_tabela = montar_tabela(forcar_inmet=forcar_inmet)
    with tabela_lock:
        if not nova_tabela.empty:
            tabela = nova_tabela
            ultima_atualizacao = datetime.now()
            log.info(f"Atualização concluída: {len(tabela)} registros.")
        else:
            log.warning("A atualização não trouxe dados novos; mantendo a tabela anterior.")

    # Open-Meteo histórico é leve (1 chamada a cada 6 h): roda aqui para já
    # entrar nos gráficos do Sheets. O ZIP do INMET (pesado, 1x/dia) fica em
    # segundo plano e aparece no ciclo seguinte.
    try:
        _atualizar_om_historico()
    except Exception as e:
        log.error(f"Erro no histórico do Open-Meteo: {e}")
    threading.Thread(target=_atualizar_historico_inmet, daemon=True).start()

    if GSHEETS_ATIVO:
        with tabela_lock:
            df_copia = tabela.copy()
        exportar_para_sheets(df_copia)

# ==========================================================
# AGENDADOR
# ==========================================================

MINUTO_ATUALIZACAO = 7   # evita a hora cheia, quando os IPs compartilhados do Render lotam o Open-Meteo

def proxima_execucao():
    agora = datetime.now()
    alvo  = agora.replace(minute=MINUTO_ATUALIZACAO, second=0, microsecond=0)
    while alvo <= agora:
        alvo += timedelta(hours=INTERVALO_ATUALIZACAO_HORAS)
    return alvo

def agendador():
    while True:
        alvo     = proxima_execucao()
        segundos = (alvo - datetime.now()).total_seconds()
        log.info(f"Próxima atualização automática agendada para {alvo.strftime('%d/%m/%Y às %H:%M')}")
        time.sleep(max(segundos, 1))
        try:
            atualizar_dados()
        except Exception:
            log.exception("Erro inesperado no ciclo de atualização")

# ==========================================================
# FLASK
# ==========================================================

app = Flask(__name__)

def _html_graficos(df):
    """Conteúdo da aba "📈 Gráficos": botão de PDF + todas as seções."""
    dados = obter_graficos(df)
    html = ('<p><a class="btn-pdf" href="/graficos.pdf">📄 Baixar PDF dos gráficos</a></p>')
    vazios = {
        SEC_ENE:   '⚠️ Estação Meteorológica sem dados de energia neste momento.',
        SEC_EST:   '⚠️ Estação Meteorológica sem leituras de temperatura neste momento.',
        SEC_OM:    '⚠️ Open-Meteo sem dados neste momento (veja o motivo na aba do Open-Meteo).',
        SEC_COMP:  '⏳ Dados de comparação ainda carregando (histórico é buscado em segundo plano). '
                   'Atualize a página em instantes.',
        SEC_INMET: '⏳ Histórico do INMET ainda carregando (é baixado 1x por dia). '
                   'Atualize a página em alguns instantes.',
    }
    for secao in ORDEM_SECOES:
        svgs = [_svg_linha(g) for g in dados["graficos"] if g["secao"] == secao]
        svgs = [s for s in svgs if s]
        if not svgs:
            if secao in vazios:
                html += f'<h2 class="sec">{secao}</h2><div class="msg-vazio">{vazios[secao]}</div>'
            continue
        html += f'<h2 class="sec">{secao}</h2>'
        if dados["notas"].get(secao):
            html += '<p class="resumo">' + " &nbsp;|&nbsp; ".join(dados["notas"][secao]) + "</p>"
        html += "".join(f'<div class="graf">{s}</div>' for s in svgs)
    return html

@app.route("/")
def inicio():
    with tabela_lock:
        df_atual = tabela.copy()

    if df_atual.empty:
        return ('<meta charset="UTF-8"><meta http-equiv="refresh" content="10">'
                '<h1>Buscando os dados pela primeira vez... a página atualiza sozinha.</h1>')

    # As duas abas do Open-Meteo aparecem sempre, mesmo se a coleta falhou
    fixas       = ["Open-Meteo – Hoje (horário)", "Open-Meteo – Previsão (diária)"]
    fontes      = fixas + [f for f in df_atual["Estacao"].unique() if f not in fixas]
    fonte_ativa = flask_request.args.get("fonte", "todas")
    eh_graf     = fonte_ativa == "graficos"

    df_exibir = df_atual if fonte_ativa in ("todas", "graficos") else \
                df_atual[df_atual["Estacao"] == fonte_ativa]

    if eh_graf:
        conteudo = _html_graficos(df_atual)
    elif df_exibir.empty:
        with _diagnostico_lock:
            info = _diagnostico.get(fonte_ativa, {})
        motivo = info.get("detalhe") or "ainda sem coleta"
        conteudo = (f'<div class="msg-vazio">⚠️ Sem dados de <strong>{fonte_ativa}</strong> '
                    f'neste momento. Motivo: {motivo}</div>')
    else:
        if fonte_ativa == "todas":
            colunas_mostrar = list(df_atual.columns)
        else:
            colunas_mostrar = [c for c in df_atual.columns if df_exibir[c].notna().any()]
            if "Estacao" not in colunas_mostrar:
                colunas_mostrar = ["Estacao"] + colunas_mostrar
        cabecalho_html = "".join(f"<th>{col}</th>" for col in colunas_mostrar)
        linhas_html    = gerar_linhas(df_exibir[colunas_mostrar].fillna("—").head(500))
        conteudo = (f'<div class="wrapper"><table><thead><tr>{cabecalho_html}</tr></thead>'
                    f'<tbody>{linhas_html}</tbody></table></div>')

    botoes = f'<a href="/" class="btn btn-todas {"btn-ativo" if fonte_ativa=="todas" else ""}">🌐 Todas</a>\n'
    botoes += f'<a href="/?fonte=graficos" class="btn src-om-hora {"btn-ativo" if eh_graf else ""}">📈 Gráficos</a>\n'
    icones = {
        "Open-Meteo – Hoje (horário)":      "🕐",
        "Open-Meteo – Previsão (diária)":   "📅",
        "Estação Meteorológica":            "🌡️",
        "Dados da Comunidade":              "🙋",
        "INMET - Cachoeira do Sul":         "📡",
        "INMET - Santa Maria Automática":   "📡",
        "INMET - Santa Maria Convencional": "📡",
    }
    for fonte in fontes:
        css   = FONTE_CSS.get(fonte, "")
        ativo = "btn-ativo" if fonte == fonte_ativa else ""
        ico   = icones.get(fonte, "")
        url   = f"/?fonte={requests.utils.quote(fonte)}"
        botoes += f'<a href="{url}" class="btn {css} {ativo}">{ico} {fonte}</a>\n'

    # Botão da estação em 3D (diagnóstico dos sensores)
    botoes += '<a href="/estacao-3d" class="btn" style="background:#2e7d32;color:#fff;">🛰️ NOSSA ESTAÇÃO</a>\n'

    total   = len(df_atual)
    exibido = 0 if eh_graf else min(500, len(df_exibir))
    rodape_atualizacao = (
        ultima_atualizacao.strftime("%d/%m/%Y às %H:%M:%S")
        if ultima_atualizacao else "—"
    )

    banner_sheets = ""
    if GSHEETS_ATIVO:
        banner_sheets = f"""
        <div class="banner-gs">
            📊 Dados sincronizados com o Google Sheets:&nbsp;
            <a href="{GSHEETS_LINK}" target="_blank"><strong>Abrir planilha →</strong></a>
            &nbsp;|&nbsp; os mesmos gráficos do site estão na aba <strong>Gráficos</strong>.
        </div>"""

    banner_comunidade = """
    <div class="banner-add">
        🙋 Tem dados meteorológicos próprios? &nbsp;
        <a href="/adicionar"><strong>Envie um CSV com seus dados →</strong></a>
    </div>"""

    return f"""<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Clima Unificado</title>
    <style>
        body {{ font-family: Arial, sans-serif; margin: 20px; background: #f0f2f5; }}
        h1   {{ color: #1565C0; margin-bottom: 4px; }}
        p    {{ margin: 4px 0 14px; color: #555; font-size: 13px; }}

        .banner-gs {{
            background: #E8F5E9; border: 1px solid #A5D6A7;
            border-radius: 8px; padding: 10px 16px; margin-bottom: 14px;
            font-size: 13px; color: #1B5E20;
        }}
        .banner-gs a {{ color: #1B5E20; }}

        .banner-add {{
            background: #EDE7F6; border: 1px solid #B39DDB;
            border-radius: 8px; padding: 10px 16px; margin-bottom: 14px;
            font-size: 13px; color: #4527A0;
        }}
        .banner-add a {{ color: #4527A0; }}

        .filtros {{ display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 18px; }}
        .btn {{
            padding: 7px 16px; border-radius: 20px; font-size: 13px;
            font-weight: bold; text-decoration: none; border: 2px solid transparent;
            cursor: pointer; transition: opacity .15s, border-color .15s;
        }}
        .btn:hover  {{ opacity: .8; }}
        .btn-ativo  {{ border-color: #222 !important; }}
        .btn-todas  {{ background: #e0e0e0; color: #333; }}

        .btn-pdf {{
            display: inline-block; background: #C62828; color: white; text-decoration: none;
            padding: 9px 20px; border-radius: 20px; font-size: 13px; font-weight: bold;
        }}
        .btn-pdf:hover {{ opacity: .85; }}

        .src-om-hora        {{ background: #B3E5FC; color: #01579B; }}
        .src-om-prev        {{ background: #C5CAE9; color: #1A237E; }}
        .src-estacao-meteo  {{ background: #FFE0B2; color: #E65100; }}
        .src-cachoeira      {{ background: #C8E6C9; color: #1B5E20; }}
        .src-sm-auto        {{ background: #FFF9C4; color: #E65100; }}
        .src-sm-conv        {{ background: #F8BBD0; color: #880E4F; }}
        .src-comunidade     {{ background: #D1C4E9; color: #4527A0; }}

        .msg-vazio {{ background: #FFF3E0; border: 1px solid #FFCC80; border-radius: 8px; padding: 12px 16px; font-size: 13px; color: #E65100; max-width: 900px; }}
        .sec {{ color: #1565C0; font-size: 17px; margin: 22px 0 6px; max-width: 900px; }}
        .resumo {{ font-size: 12px; color: #333; max-width: 900px; margin: -6px 0 16px; }}
        .graf {{ background: white; border-radius: 8px; padding: 12px; margin-bottom: 16px; max-width: 900px; }}

        .wrapper {{ overflow-x: auto; }}
        table    {{ border-collapse: collapse; width: 100%; font-size: 12px; background: white; min-width: 900px; }}
        thead th {{
            background: #1565C0; color: white; padding: 8px 6px;
            position: sticky; top: 0; white-space: nowrap;
        }}
        td {{ border: 1px solid #ddd; padding: 5px 6px; text-align: center; white-space: nowrap; }}

        tr.src-om-hora       td {{ background: #E1F5FE; }}
        tr.src-om-prev       td {{ background: #E8EAF6; }}
        tr.src-estacao-meteo td {{ background: #FFF3E0; }}
        tr.src-cachoeira     td {{ background: #E8F5E9; }}
        tr.src-sm-auto       td {{ background: #FFFDE7; }}
        tr.src-sm-conv       td {{ background: #FCE4EC; }}
        tr.src-comunidade    td {{ background: #EDE7F6; }}
    </style>
</head>
<body>
    <h1>🌦️ Clima Unificado – INMET + Open-Meteo</h1>
    <p>Total de registros: <strong>{total}</strong> &nbsp;|&nbsp;
       Exibindo: <strong>{exibido}</strong> &nbsp;|&nbsp;
       Fonte: <strong>{fonte_ativa}</strong> &nbsp;|&nbsp;
       Última atualização: <strong>{rodape_atualizacao}</strong></p>

    {banner_sheets}
    {banner_comunidade}

    <div class="filtros">
        {botoes}
    </div>

    {conteudo}
</body>
</html>"""

@app.route("/graficos.pdf")
def baixar_pdf_graficos():
    """Baixa um PDF com todos os gráficos do site."""
    with tabela_lock:
        df_atual = tabela.copy()
    if df_atual.empty:
        return Response("Os dados ainda estão sendo buscados. Tente de novo em alguns segundos.",
                        status=503, mimetype="text/plain; charset=utf-8")
    try:
        pdf = _gerar_pdf_graficos(obter_graficos(df_atual))
    except (ImportError, subprocess.SubprocessError) as e_import:
        log.error(f"reportlab indisponível ({e_import}); adicione 'reportlab' ao requirements.txt.")
        return Response("PDF indisponível: falta instalar a biblioteca reportlab no servidor.",
                        status=500, mimetype="text/plain; charset=utf-8")
    except Exception as e:
        log.error(f"Erro ao gerar o PDF dos gráficos: {e}")
        return Response("Não foi possível gerar o PDF agora.", status=500,
                        mimetype="text/plain; charset=utf-8")
    nome = f"graficos-clima-{date.today().isoformat()}.pdf"
    return Response(pdf, mimetype="application/pdf",
                    headers={"Content-Disposition": f"attachment; filename={nome}"})

def _data_mais_recente_por_fonte(df):
    """
    Para cada fonte, acha a data/hora mais recente nos dados. Reconhece
    as colunas do ZIP ('Data', 'Hora') e da API do INMET ('DT_MEDICAO',
    'HR_MEDICAO'). Usado só para diagnóstico no /status.
    """
    resultado = {}
    if df.empty:
        return resultado

    for fonte in df["Estacao"].unique():
        df_f = df[df["Estacao"] == fonte]
        col_data = encontrar_coluna(df_f.columns, "DATA") or encontrar_coluna(df_f.columns, "DT", "MEDICAO")
        if col_data is None:
            resultado[fonte] = "coluna de data não encontrada"
            continue
        try:
            valores_data = df_f[col_data].astype(str)
            col_hora = encontrar_coluna(df_f.columns, "HORA") or encontrar_coluna(df_f.columns, "HR", "MEDICAO")
            if col_hora is not None:
                valores = (valores_data + " " + df_f[col_hora].astype(str)).tolist()
            else:
                valores = valores_data.tolist()
            resultado[fonte] = max(valores) if valores else "sem dados"
        except Exception as e:
            resultado[fonte] = f"erro ao calcular: {e}"
    return resultado

@app.route("/adicionar", methods=["GET", "POST"])
def adicionar_dado():
    """
    Formulário público: qualquer pessoa pode enviar um CSV com dados
    meteorológicos próprios (qualquer conjunto de colunas). As linhas
    válidas vão para a aba "Dados da Comunidade" e entram na tabela
    unificada.

    ATENÇÃO: não há login nem validação de veracidade. Os dados aparecem
    identificados como "Dados da Comunidade" (autodeclarados).
    """
    erro        = None
    sucesso_qtd = None
    ignoradas   = 0

    if flask_request.method == "POST":
        nome    = flask_request.form.get("nome", "").strip()
        arquivo = flask_request.files.get("arquivo")

        if not arquivo or arquivo.filename == "":
            erro = "Selecione um arquivo .csv para enviar."
        elif not arquivo.filename.lower().endswith(".csv"):
            erro = "O arquivo precisa ser um .csv."
        else:
            try:
                conteudo = arquivo.read()
                linhas, total, ignoradas = _processar_csv_comunidade(conteudo, nome)
                if not linhas:
                    erro = ("Nenhuma linha com dados foi encontrada nesse CSV — parece estar "
                            "vazio ou só com linhas em branco.")
                else:
                    _salvar_dados_comunidade(linhas)
                    sucesso_qtd = len(linhas)
                    # atualiza a tabela em segundo plano
                    threading.Thread(target=atualizar_dados, daemon=True).start()
            except Exception as e:
                log.error(f"Erro ao processar CSV da comunidade: {e}")
                erro = "Não foi possível ler esse arquivo. Confira o formato (CSV) e tente novamente."

    mensagem_html = ""
    if sucesso_qtd is not None:
        extra = f" ({ignoradas} linha(s) ignorada(s) por estarem vazias)" if ignoradas else ""
        mensagem_html = (
            f'<div class="msg msg-ok">✅ {sucesso_qtd} registro(s) enviado(s){extra}! '
            f'Pode levar alguns segundos para aparecer na tabela.</div>'
        )
    elif erro:
        mensagem_html = f'<div class="msg msg-erro">⚠️ {erro}</div>'

    colunas_modelo = "".join(f"<li>{c}</li>" for c in CAMPOS_COMUNIDADE)

    return f"""<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Adicionar dados — Clima Unificado</title>
    <style>
        body {{ font-family: Arial, sans-serif; margin: 20px; background: #f0f2f5; }}
        h1   {{ color: #4527A0; margin-bottom: 4px; }}
        p.info {{ color: #555; font-size: 13px; margin-bottom: 20px; }}
        a.voltar {{ font-size: 13px; color: #1565C0; text-decoration: none; }}
        form {{
            background: white; border-radius: 10px; padding: 20px 24px;
            max-width: 460px; box-shadow: 0 1px 4px rgba(0,0,0,.1);
        }}
        label {{ display: block; font-size: 13px; font-weight: bold; color: #333; margin: 12px 0 4px; }}
        input[type="text"], input[type="file"] {{
            width: 100%; padding: 8px 10px; border: 1px solid #ccc; border-radius: 6px;
            font-size: 14px; box-sizing: border-box; background: white;
        }}
        button {{
            margin-top: 18px; background: #4527A0; color: white; border: none;
            padding: 10px 22px; border-radius: 20px; font-size: 14px; font-weight: bold;
            cursor: pointer;
        }}
        button:hover {{ opacity: .85; }}
        .msg {{ padding: 10px 14px; border-radius: 8px; font-size: 13px; margin-bottom: 16px; max-width: 460px; }}
        .msg-ok    {{ background: #E8F5E9; border: 1px solid #A5D6A7; color: #1B5E20; }}
        .msg-erro  {{ background: #FFEBEE; border: 1px solid #EF9A9A; color: #B71C1C; }}
        .modelo {{
            background: #F3E5F5; border: 1px solid #CE93D8; border-radius: 8px;
            padding: 12px 16px; max-width: 460px; font-size: 12px; color: #4A148C; margin-top: 18px;
        }}
        .modelo ul {{ margin: 6px 0 8px 18px; padding: 0; }}
        .modelo a {{ color: #4527A0; font-weight: bold; }}
    </style>
</head>
<body>
    <a class="voltar" href="/">← Voltar para a tabela</a>
    <h1>🙋 Adicionar dados meteorológicos</h1>
    <p class="info">Envie um arquivo CSV com seus dados (de uma planilha, estação caseira, etc.).
       Qualquer CSV é aceito — pode ter as colunas que você já tiver, com o nome que já tiver;
       não é preciso adaptar o arquivo a um formato específico. Cada linha do arquivo vira um
       registro na tabela, identificado como "Dados da Comunidade".</p>

    {mensagem_html}

    <form method="POST" action="/adicionar" enctype="multipart/form-data">
        <label>Nome ou apelido (usado se o CSV não tiver essa coluna)</label>
        <input type="text" name="nome" placeholder="Opcional">

        <label>Arquivo CSV</label>
        <input type="file" name="arquivo" accept=".csv" required>

        <button type="submit">Enviar CSV</button>
    </form>

    <div class="modelo">
        Nenhuma coluna é obrigatória — pode enviar seu CSV do jeito que ele já está.
        Se o arquivo tiver colunas parecidas com estas (sem precisar ser o nome exato — sem
        acento, "temp", "chuva" etc. também são reconhecidos), elas são identificadas
        automaticamente:
        <ul>{colunas_modelo}</ul>
        Qualquer outra coluna do arquivo é mantida do jeito que veio e também entra na tabela.
        <br><a href="/modelo-comunidade.csv">📥 Baixar modelo de CSV (opcional, só como referência)</a>
    </div>
</body>
</html>"""

@app.route("/modelo-comunidade.csv")
def modelo_comunidade_csv():
    """CSV de exemplo com o cabeçalho esperado."""
    linhas_exemplo = [
        CAMPOS_COMUNIDADE,
        ["Maria", "Cachoeira do Sul - Centro", "2026-09-02", "14:00",
         "27.5", "60", "8", "0", "650", "Céu limpo"],
    ]
    texto_csv = "\n".join(";".join(str(v) for v in linha) for linha in linhas_exemplo)
    return Response(
        texto_csv,
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=modelo-dados-comunidade.csv"},
    )

# ==========================================================
# ESTAÇÃO 3D — diagnóstico visual dos sensores (verde = OK, vermelho = problema)
# ==========================================================
# /estacao-3d          -> página com a estação em 3D (gira, aproxima, toque nos sensores)
# /api/estacao-status  -> JSON com o status mais recente de cada sensor, lido da
#                         base minuto a minuto da Estação Meteorológica (colunas "Status ...").
# A página consulta a API a cada 60 s, então as cores acompanham o ciclo do app.

ESTACAO_SENSORES = {
    "dht22":  {"chaves": ("DHT22",),           "valores": ("TEMP", "UMID")},
    "bmp280": {"chaves": ("BMP280",),          "valores": ("PRESS",)},
    "pluv":   {"chaves": ("PLUVI",),           "valores": ("CHUVA", "PLUV", "PRECIP")},
    "anem":   {"chaves": ("ANEM",),            "valores": ("VENTO", "VELOC")},
    "biruta": {"chaves": ("BIRUTA",),          "valores": ("DIREC", "DIREÇ")},
    "nivel":  {"chaves": ("NIVEL", "NÍVEL"),   "valores": ("NIVEL", "NÍVEL")},
}

def _status_estacao():
    vazio = {"sensores": {}, "leitura": None}
    df = _estacao_completa.dropna(axis=1, how="all")
    if df.empty:
        return vazio

    linha = df.iloc[-1]  # leitura mais recente (minuto a minuto)
    sensores = {}
    for sid, cfg in ESTACAO_SENSORES.items():
        col_status = next(
            (c for c in df.columns
             if "STATUS" in str(c).upper() and any(k in str(c).upper() for k in cfg["chaves"])),
            None,
        )
        if col_status is None:
            continue
        bruto  = str(linha[col_status]).strip()
        up     = bruto.upper()
        estado = "ok" if up == "OK" else ("erro" if up in ("ERRO", "TRAVADO") else "desc")

        valores = {}
        for c in df.columns:
            nome = str(c).upper()
            if "STATUS" in nome or c == "Estacao":
                continue
            if any(k in nome for k in cfg["valores"]):
                v = str(linha[c]).strip()
                if v and v.lower() != "nan":
                    valores[str(c)] = v
            if len(valores) >= 3:
                break
        sensores[sid] = {"estado": estado, "rotulo": bruto, "valores": valores}

    col_d = encontrar_coluna(df.columns, "DATA")
    col_h = encontrar_coluna(df.columns, "HORA")
    leitura = " ".join(str(linha[c]) for c in (col_d, col_h) if c)
    return {"sensores": sensores, "leitura": leitura or None}

@app.route("/api/estacao-status")
def api_estacao_status():
    return jsonify(_status_estacao())

@app.route("/estacao-3d")
def estacao_3d():
    return ESTACAO_3D_HTML

ESTACAO_3D_HTML = r"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>NOSSA ESTAÇÃO — Diagnóstico 3D</title>
<style>
html,body{margin:0;height:100%;font-family:Arial,sans-serif;background:#bfe0f5;overflow:hidden}
#c{position:fixed;inset:0;width:100%;height:100%;touch-action:none}
.topo{position:fixed;top:0;left:0;right:0;z-index:2;padding:8px 12px;background:rgba(255,255,255,.9);font-size:13px;display:flex;justify-content:space-between;gap:10px}
.topo a{color:#1565C0;font-weight:bold;text-decoration:none;white-space:nowrap}
#rodape{position:fixed;left:8px;right:8px;bottom:8px;z-index:2;display:flex;flex-direction:column;gap:6px}
#info{background:rgba(255,255,255,.93);border-left:6px solid #9e9e9e;border-radius:10px;padding:8px 12px;font-size:13px;line-height:1.5}
#lista{display:flex;flex-wrap:wrap;gap:6px}
.chip{background:#fff;border:2px solid #9e9e9e;border-radius:18px;padding:6px 10px;font-size:12px;font-weight:bold;cursor:pointer}
.chip i{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:6px;background:#9e9e9e}
</style>
</head>
<body>
<div class="topo"><a href="/">← Tabela</a><b>🛰️ NOSSA ESTAÇÃO</b><span id="resumo">carregando…</span></div>
<canvas id="c"></canvas>
<div id="rodape"><div id="info">Arraste para girar. Toque num sensor para ver o diagnóstico.</div><div id="lista"></div></div>
<script src="https://cdn.jsdelivr.net/npm/three@0.128.0/build/three.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/three@0.128.0/examples/js/controls/OrbitControls.js"></script>
<script>
(function(){
const NOMES={dht22:"DHT22 · temperatura e umidade",bmp280:"BMP280 · pressão",pluv:"Pluviômetro",anem:"Anemômetro",biruta:"Biruta",nivel:"Sensor de nível"};
const COR={ok:0x2ecc71,erro:0xe53935,desc:0x9e9e9e};
const HEX={ok:"#2ecc71",erro:"#e53935",desc:"#9e9e9e"};
const TXT={ok:"#1b8f4a",erro:"#c62828",desc:"#666"};
let dados={sensores:{}},sel=null,alvo=null;

const cv=document.getElementById("c");
const R=new THREE.WebGLRenderer({canvas:cv,antialias:true});
R.setPixelRatio(Math.min(window.devicePixelRatio||1,2));
const S=new THREE.Scene();S.background=new THREE.Color(0x5b93ea);
const cam=new THREE.PerspectiveCamera(45,1,.1,100);cam.position.set(4.6,2.6,6);
const ctl=new THREE.OrbitControls(cam,cv);
ctl.target.set(0,1.6,0);ctl.maxPolarAngle=1.5;ctl.minDistance=1.2;ctl.maxDistance=14;ctl.enableDamping=true;
S.add(new THREE.HemisphereLight(0xffffff,0x557744,.9));
const sol=new THREE.DirectionalLight(0xffffff,.9);sol.position.set(4,7,5);sol.castShadow=true;sol.shadow.mapSize.set(2048,2048);
Object.assign(sol.shadow.camera,{left:-4,right:4,top:4,bottom:-4,near:1,far:20});sol.shadow.camera.updateProjectionMatrix();sol.shadow.bias=-.0005;S.add(sol);R.shadowMap.enabled=true;

const mat=(c,o)=>new THREE.MeshStandardMaterial(Object.assign({color:c,roughness:.65},o||{}));
const PRETO=mat(0x161616),BRANCO=mat(0xf4f4f2),METAL=mat(0x9aa0a6,{metalness:.6,roughness:.4});
const B=(w,h,d)=>new THREE.BoxGeometry(w,h,d);
const C=(rt,rb,h,n)=>new THREE.CylinderGeometry(rt,rb,h,n||20);
const V=(x,y,z)=>new THREE.Vector3(x,y,z);
function add(geo,m,x,y,z,pai){const o=new THREE.Mesh(geo,m);o.position.set(x||0,y||0,z||0);o.castShadow=true;o.receiveShadow=true;(pai||S).add(o);return o}
function tubo(a,b,s,m){const d=new THREE.Vector3().subVectors(b,a);const o=new THREE.Mesh(B(s,d.length(),s),m);
  o.position.copy(a).addScaledVector(d,.5);o.quaternion.setFromUnitVectors(V(0,1,0),d.clone().normalize());o.castShadow=true;S.add(o);return o}
function tex(w,h,fn){const c=document.createElement("canvas");c.width=w;c.height=h;fn(c.getContext("2d"),w,h);return new THREE.CanvasTexture(c)}
function plano(w,h,t,x,y,z){const o=new THREE.Mesh(new THREE.PlaneGeometry(w,h),new THREE.MeshBasicMaterial({map:t}));o.position.set(x,y,z);S.add(o);return o}

/* cenário: gramado, terra e prédio com faixa azul ao fundo */
const chao=add(new THREE.CircleGeometry(20,48),mat(0x6f8f3a,{roughness:1}),0,0,0);chao.rotation.x=-Math.PI/2;chao.castShadow=false;
[[-3,-2.5,1.3],[2.8,-3.5,1.7]].forEach(p=>{const t=add(new THREE.CircleGeometry(p[2],24),mat(0x9a5a3c,{roughness:1}),p[0],.005,p[1]);t.rotation.x=-Math.PI/2;t.castShadow=false});
add(B(24,4.4,.3),mat(0xf1f2f0),0,2.2,-7);
add(B(24,.4,.5),mat(0x1f4fa8),0,3.95,-6.85);
for(let r=0;r<2;r++)for(let i=-4;i<=4;i++){
  add(B(1.9,1,.05),mat(0xf4f4f4),i*2.6,1+r*1.5,-6.82);
  add(B(1.78,.88,.06),mat(0x34495c,{roughness:.15,metalness:.3}),i*2.6,1+r*1.5,-6.8)}

/* mastro quadrado preto, tripé de tubo quadrado, bandeja da bateria */
add(B(.05,2.95,.05),PRETO,0,1.525,0);
add(B(.06,.01,.06),PRETO,0,3.005,0);
[90,210,330].forEach(d=>{const a=d*Math.PI/180;tubo(V(0,.85,0),V(Math.cos(a)*1.05,.02,Math.sin(a)*1.05),.045,PRETO)});
tubo(V(.11,.9,.2),V(.11,.68,.2),.025,PRETO);
add(B(.34,.02,.28),PRETO,0,.9,.14);
add(B(.34,.04,.01),PRETO,0,.93,.275);
add(B(.01,.04,.28),PRETO,-.165,.93,.14);add(B(.01,.04,.28),PRETO,.165,.93,.14);
tubo(V(.03,2.92,0),V(.03,1.4,.04),.008,PRETO);                 /* cabo descendo pelo mastro */

/* bateria Freedom DF700 com tampa branca e cinta preta */
const texBat=tex(256,128,(g,w,h)=>{g.fillStyle="#111";g.fillRect(0,0,w,h);g.fillStyle="#fff";g.font="italic bold 38px Arial";
  g.fillText("FREEDOM",12,48);g.font="14px Arial";g.fillText("ESTACIONÁRIA",14,70);g.fillStyle="#d8232a";g.fillRect(150,84,100,6);
  g.fillStyle="#fff";g.font="bold 20px Arial";g.fillText("DF700",14,112)});
add(B(.24,.17,.17),mat(0xc8201e,{roughness:.5}),0,.995,.125);
plano(.2,.1,texBat,0,.99,.2105);
add(B(.02,.176,.174),PRETO,-.06,.995,.125);
add(B(.27,.025,.19),BRANCO,0,1.0925,.125);
add(B(.272,.007,.192),PRETO,0,1.095,.125);

/* caixa Brasiltec com tampa transparente: controlador solar, placa e cabos por dentro */
const texCtl=tex(128,80,(g,w,h)=>{g.fillStyle="#2c7fd6";g.fillRect(0,0,w,h);g.fillStyle="#cfe0d0";g.fillRect(40,14,50,30);
  g.fillStyle="#222";g.font="bold 22px Arial";g.fillText("14.3V",44,38);g.fillStyle="#fff";g.font="7px Arial";
  g.fillText("SOLAR CHARGE CONTROLLER",18,9);g.fillStyle="#111";[34,64,94].forEach(x=>{g.beginPath();g.arc(x,62,7,0,6.3);g.fill()});
  g.fillStyle="#333";g.fillRect(98,16,20,20)});
add(B(.2,.3,.07),mat(0xd6dadd),0,1.255,.06);
const lid=add(B(.2,.3,.05),mat(0xdceaf2,{transparent:true,opacity:.18,roughness:.05}),0,1.255,.12);lid.castShadow=false;lid.material.depthWrite=false;
[[-.103,1.33],[-.103,1.18],[.103,1.33],[.103,1.18]].forEach(p=>add(B(.012,.045,.03),BRANCO,p[0],p[1],.1));
add(B(.1,.065,.02),mat(0x111111),0,1.34,.105);
plano(.092,.058,texCtl,0,1.34,.1155);
add(B(.13,.1,.006),mat(0xa65f33),0,1.2,.098);
add(B(.04,.04,.008),mat(0x2f68b8),-.04,1.205,.105);
add(B(.05,.03,.008),mat(0x20262b),.015,1.215,.105);
add(B(.03,.02,.003),METAL,.02,1.215,.11);
for(let k=0;k<4;k++)add(B(.014,.016,.012),mat(0x2faa4a),-.055+k*.016,1.145,.103);
add(new THREE.TorusGeometry(.065,.003,6,28),mat(0x62aee0),-.02,1.19,.115);
add(new THREE.TorusGeometry(.075,.0035,6,28),mat(0x6b4a3a),.01,1.16,.118);
add(B(.02,.1,.002),mat(0xe0cfa0),.01,1.19,.122).rotation.z=.55;
add(new THREE.SphereGeometry(.004,8,6),new THREE.MeshBasicMaterial({color:0x3a6bff}),0,1.225,.11);

/* painel solar inclinado, no lado oposto da caixa, com moldura preta */
const texPv=tex(128,160,(g,w,h)=>{g.fillStyle="#1d3b8a";g.fillRect(0,0,w,h);g.strokeStyle="#8fb0e8";g.lineWidth=1.5;
  for(let i=0;i<=6;i++){g.beginPath();g.moveTo(i*w/6,0);g.lineTo(i*w/6,h);g.stroke()}
  for(let j=0;j<=8;j++){g.beginPath();g.moveTo(0,j*h/8);g.lineTo(w,j*h/8);g.stroke()}});
const pg=new THREE.Group();pg.position.set(0,1.53,-.03);pg.rotation.x=-.45;S.add(pg);
add(B(.39,.012,.31),METAL,0,-.006,-.15,pg);
add(B(.38,.018,.3),mat(0x1f3b8f,{metalness:.3,roughness:.3}),0,.002,-.15,pg);
const pv=new THREE.Mesh(new THREE.PlaneGeometry(.36,.28),new THREE.MeshStandardMaterial({map:texPv,roughness:.3,metalness:.2}));
pv.rotation.x=-Math.PI/2;pv.position.set(0,.0115,-.15);pg.add(pv);
[-.1,.1].forEach(x=>tubo(V(x,1.5,-.03),V(x,1.4,-.25),.012,PRETO));

/* abraçadeiras, suporte do pluviômetro e haste do braço do anemômetro */
add(B(.062,.022,.062),METAL,0,1.74,0);
add(B(.062,.022,.062),METAL,0,1.67,0);
add(B(.07,.014,.14),BRANCO,0,1.74,.1);
add(B(.45,.022,.03),BRANCO,-.225,2.95,0);
add(B(.07,.04,.07),BRANCO,0,2.96,0);
add(C(.02,.02,.2,12),PRETO,-.45,2.95,0);

/* sensores: cada um é um grupo com um "halo" colorido (verde/vermelho) */
const SN={};
function novo(id,x,y,z,r){const g=new THREE.Group();g.position.set(x,y,z);g.userData.id=id;
  const h=new THREE.Mesh(new THREE.SphereGeometry(r,16,12),new THREE.MeshBasicMaterial({color:COR.desc,transparent:true,opacity:.28,depthWrite:false}));
  g.add(h);S.add(g);SN[id]={g:g,h:h,mats:[],giro:null,estado:"desc"};return SN[id]}
function parte(id,geo,cor,x,y,z,pai){const m=mat(cor);SN[id].mats.push(m);return add(geo,m,x,y,z,pai||SN[id].g)}

/* anemômetro (conchas) no alto, na ponta do braço branco */
let s=novo("anem",-.45,3.07,0,.11);
parte("anem",C(.022,.03,.07,16),0x1a1a1a,0,-.02,0);
const rot=new THREE.Group();rot.position.y=.03;s.g.add(rot);s.giro=rot;
parte("anem",C(.005,.005,.03,8),0xcccccc,0,.01,0,rot);
for(let k=0;k<3;k++){const a=k*2*Math.PI/3,c=Math.cos(a),n=Math.sin(a);
  parte("anem",B(.07,.006,.006),0xe8e8e8,c*.035,0,n*.035,rot).rotation.y=-a;
  parte("anem",new THREE.SphereGeometry(.026,12,8,0,Math.PI*2,0,Math.PI/2),0xffffff,c*.07,0,n*.07,rot).rotation.x=Math.PI/2}

/* biruta logo abaixo do anemômetro: aleta larga + haste */
s=novo("biruta",-.45,2.86,0,.1);
parte("biruta",C(.022,.018,.06,16),0x1a1a1a,0,.02,0);
const sw=new THREE.Group();sw.position.y=-.02;s.g.add(sw);s.giro=sw;
parte("biruta",B(.22,.008,.008),0xf2f2f2,.02,0,0,sw);
parte("biruta",B(.075,.045,.004),0xffffff,-.08,0,0,sw);

/* pluviômetro branco no suporte em L, com etiqueta azul */
s=novo("pluv",0,1.84,.125,.14);
parte("pluv",C(.06,.06,.17,28),0xffffff,0,0,0);
parte("pluv",C(.078,.078,.022,28),0xeeeeea,0,.085,0);
add(C(.062,.062,.003,28),PRETO,0,.097,0,s.g);
add(B(.002,.02,.05),mat(0x1f5fbf),.061,-.025,0,s.g);
add(C(.008,.008,.002,16),mat(0x2aa84a),.062,-.025,.015,s.g).rotation.z=Math.PI/2;

/* DHT22 dentro do abrigo anti-radiação (pratos empilhados) */
s=novo("dht22",0,1.63,.09,.11);
for(let k=0;k<5;k++)parte("dht22",C(.032,.062,.012,24),0xffffff,0,.04-k*.02,0);
parte("dht22",C(.012,.012,.1,10),0xdddddd,0,0,0);
add(B(.03,.018,.05),BRANCO,0,.04,-.05,s.g);
add(B(.02,.13,.004),BRANCO,0,-.1,-.062,s.g);

/* BMP280 na placa, dentro da caixa */
s=novo("bmp280",.045,1.165,.108,.06);
parte("bmp280",B(.02,.02,.006),0xb8bcc2,0,0,0);

/* nível: halo na bateria (ver observação na resposta) */
novo("nivel",0,.995,.125,.19);

/* lista de botões */
const lista=document.getElementById("lista"),info=document.getElementById("info"),chips={};
Object.keys(NOMES).forEach(id=>{const d=document.createElement("div");d.className="chip";
  d.innerHTML="<i></i>"+NOMES[id].split(" · ")[0];d.onclick=()=>selecionar(id);lista.appendChild(d);chips[id]=d});

function esc(t){return String(t).replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]))}

function mostrar(id){const d=dados.sensores[id],st=d?d.estado:"desc";
  info.style.borderLeftColor=HEX[st];
  const simb=st==="ok"?"✔ ":st==="erro"?"✖ ":"? ";
  let h="<b>"+NOMES[id]+"</b><br><span style=\"color:"+TXT[st]+";font-weight:bold\">"+(d?simb+esc(d.rotulo||"sem status"):"Sem dado na planilha")+"</span>";
  if(d)for(const k in d.valores)h+="<br>"+esc(k)+": "+esc(d.valores[k]);
  info.innerHTML=h}

function selecionar(id){sel=id;mostrar(id);alvo=SN[id].g.position.clone();
  for(const k in SN)SN[k].h.scale.setScalar(k===id?1.35:1)}

function aplicar(){let ok=0,tot=0;
  for(const id in SN){const d=dados.sensores[id],st=d?d.estado:"desc",c=COR[st],x=SN[id];x.estado=st;
    x.h.material.color.setHex(c);
    x.mats.forEach(m=>{m.emissive.setHex(c);m.emissiveIntensity=.4});
    chips[id].firstChild.style.background=HEX[st];chips[id].style.borderColor=HEX[st];
    if(d){tot++;if(st==="ok")ok++}}
  document.getElementById("resumo").textContent=tot?(ok+" de "+tot+" sensores OK"+(dados.leitura?" · leitura: "+dados.leitura:"")):"Sem dados da estação";
  if(sel)mostrar(sel)}

async function carregar(){
  try{const r=await fetch("/api/estacao-status");dados=await r.json()}catch(e){dados={sensores:{}}}
  aplicar()}
carregar();setInterval(carregar,60000);

/* toque/clique num sensor (ignora arrastes) */
const ray=new THREE.Raycaster(),pt=new THREE.Vector2();let p0=null;
cv.addEventListener("pointerdown",e=>{p0=[e.clientX,e.clientY]});
cv.addEventListener("pointerup",e=>{
  if(!p0||Math.hypot(e.clientX-p0[0],e.clientY-p0[1])>6)return;
  pt.set(e.clientX/innerWidth*2-1,-(e.clientY/innerHeight)*2+1);ray.setFromCamera(pt,cam);
  const hit=ray.intersectObjects(Object.values(SN).map(v=>v.g),true)[0];
  if(hit){let o=hit.object;while(o&&!(o.userData&&o.userData.id))o=o.parent;if(o)selecionar(o.userData.id)}});

function ajustar(){const w=innerWidth,h=innerHeight;R.setSize(w,h,false);cam.aspect=w/h;cam.fov=w<h?62:45;cam.updateProjectionMatrix()}
addEventListener("resize",ajustar);ajustar();

const t0=performance.now();
(function anima(){requestAnimationFrame(anima);const t=(performance.now()-t0)/1000;
  if(SN.anem.estado==="ok")SN.anem.giro.rotation.y+=.08;          /* travado = parado */
  if(SN.biruta.estado==="ok")SN.biruta.giro.rotation.y=Math.sin(t*.8)*.7;
  for(const k in SN){const v=SN[k];v.h.material.opacity=v.estado==="erro"?.22+.2*Math.sin(t*5):.28}
  if(alvo){ctl.target.lerp(alvo,.1);if(ctl.target.distanceTo(alvo)<.02)alvo=null}
  ctl.update();R.render(S,cam)})();
})();
</script>
</body>
</html>"""

@app.route("/status")
def status():
    """
    Checa se o servidor está vivo (útil para keep-alive) e mostra a
    data/hora mais recente presente em cada fonte de dados.
    """
    with tabela_lock:
        df_atual = tabela.copy()
    return {
        "ok": True,
        "ultima_atualizacao_do_app": str(ultima_atualizacao),
        "dado_mais_recente_por_fonte": _data_mais_recente_por_fonte(df_atual),
        "total_registros": len(df_atual),
    }

@app.route("/atualizar")
def forcar_atualizacao():
    """
    Dispara uma atualização manual. Use /atualizar?inmet=1 apenas para
    forçar o caminho de RESERVA (ZIP anual) a ignorar o cache de hash.
    """
    forcar_inmet = flask_request.args.get("inmet") == "1"
    threading.Thread(target=atualizar_dados, kwargs={"forcar_inmet": forcar_inmet}, daemon=True).start()
    mensagem = "Atualização disparada em segundo plano."
    if forcar_inmet:
        mensagem += " Cache de reserva (ZIP) forçado a reprocessar, se for usado."
    return {"ok": True, "mensagem": mensagem}

def gerar_linhas(df):
    html = ""
    for _, row in df.iterrows():
        estacao = str(row.get("Estacao", ""))
        css     = FONTE_CSS.get(estacao, "")
        celulas = "".join(f"<td>{v}</td>" for v in row)
        html   += f'<tr class="row {css}">{celulas}</tr>\n'
    return html

# ==========================================================
# EXECUÇÃO PRINCIPAL
# ==========================================================

if __name__ == "__main__":
    log.info("Buscando dados iniciais (em segundo plano)...")
    # Em segundo plano: o servidor abre a porta logo, sem esperar a
    # primeira coleta + exportação para o Sheets terminar.
    threading.Thread(target=atualizar_dados, daemon=True).start()

    threading.Thread(target=agendador, daemon=True).start()

    porta = int(os.environ.get("PORT", 5000))
    log.info(f"Servidor iniciado na porta {porta}")
    if GSHEETS_ATIVO:
        log.info(f"PLANILHA GOOGLE SHEETS: {GSHEETS_LINK}")
    app.run(host="0.0.0.0", port=porta, threaded=True)
