# -*- coding: utf-8 -*-
"""
Pipeline na nuvem: Google Drive -> Google BigQuery (Veículos / Senatran & Fenabrave)
===================================================================================
Lê os arquivos de bases da pasta do Google Drive (suporta Service Account privada
via GCP_SA_KEY/GDRIVE_SA_KEY e fallback para pasta pública via gdown), aplica os
mesmos filtros e agrupamentos leves do Power BI (reduzindo ~12,6 GB brutos para
~300 MB tratados) e grava no dataset `Veiculos` no Google BigQuery.
"""

import csv
import io
import json
import logging
import os
import re
import sys
import tempfile
import unicodedata
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import pandas as pd
from google.cloud import bigquery
from google.oauth2 import service_account

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("Atualizador_Veiculos_BQ")

BRT_TZ = timezone(timedelta(hours=-3))
DEFAULT_GDRIVE_FOLDER_ID = "1PAYZ2VAqckhzVJreg9qhjcIyyUHVgRa9"
DEFAULT_DATASET_ID = "Veiculos"

MAPA_MESES = {
    "janeiro": 1,
    "fevereiro": 2,
    "março": 3,
    "marco": 3,
    "abril": 4,
    "maio": 5,
    "junho": 6,
    "julho": 7,
    "agosto": 8,
    "setembro": 9,
    "outubro": 10,
    "novembro": 11,
    "dezembro": 12,
}

MES_ABREV = {
    1: "Jan", 2: "Fev", 3: "Mar", 4: "Abr", 5: "Mai", 6: "Jun",
    7: "Jul", 8: "Ago", 9: "Set", 10: "Out", 11: "Nov", 12: "Dez",
}

MES_CANONICO = {
    1: "Janeiro", 2: "Fevereiro", 3: "Março", 4: "Abril", 5: "Maio", 6: "Junho",
    7: "Julho", 8: "Agosto", 9: "Setembro", 10: "Outubro", 11: "Novembro", 12: "Dezembro",
}

MAPA_REGIOES = {
    "ACRE": "Norte",
    "ALAGOAS": "Nordeste",
    "AMAPA": "Norte",
    "AMAZONAS": "Norte",
    "BAHIA": "Nordeste",
    "CEARA": "Nordeste",
    "DISTRITO FEDERAL": "Centro Oeste",
    "ESPIRITO SANTO": "Sudeste",
    "GOIAS": "Centro Oeste",
    "MARANHAO": "Nordeste",
    "MATO GROSSO": "Centro Oeste",
    "MATO GROSSO DO SUL": "Centro Oeste",
    "MINAS GERAIS": "Sudeste",
    "PARA": "Norte",
    "PARAIBA": "Nordeste",
    "PARANA": "Sul",
    "PERNAMBUCO": "Nordeste",
    "PIAUI": "Nordeste",
    "RIO DE JANEIRO": "Sudeste",
    "RIO GRANDE DO NORTE": "Nordeste",
    "RIO GRANDE DO SUL": "Sul",
    "RONDONIA": "Norte",
    "RORAIMA": "Norte",
    "SANTA CATARINA": "Sul",
    "SAO PAULO": "Sudeste",
    "SERGIPE": "Nordeste",
    "TOCANTINS": "Norte",
}

EXCEL_ALVOS = {
    "fenabrave_ranking_automoveis_mensal.xlsx",
    "veiculos_cadastro_higienizado.xlsx",
    "marca modelo com combustivel.xlsx",
    "de_para_estados_municipios.xlsx",
}


def norm_str(txt: str) -> str:
    txt = str(txt or "").strip()
    sem_acento = "".join(
        c for c in unicodedata.normalize("NFKD", txt) if not unicodedata.combining(c)
    )
    return re.sub(r"\s+", " ", sem_acento).lower()


def carregar_credenciais_gcp():
    sa_raw = (os.environ.get("GCP_SA_KEY") or os.environ.get("GDRIVE_SA_KEY") or "").strip()
    if not sa_raw:
        raise RuntimeError(
            "Variável GCP_SA_KEY não configurada. Adicione o JSON da Service Account nos Secrets do GitHub."
        )
    if os.path.isfile(sa_raw):
        with open(sa_raw, "r", encoding="utf-8") as f:
            info = json.load(f)
    else:
        info = json.loads(sa_raw)

    project_id = (os.environ.get("GCP_PROJECT_ID") or info.get("project_id") or "").strip()
    if not project_id:
        raise RuntimeError("Não foi possível determinar o GCP_PROJECT_ID.")

    bq_creds = service_account.Credentials.from_service_account_info(
        info,
        scopes=["https://www.googleapis.com/auth/cloud-platform"],
    )
    drive_creds = service_account.Credentials.from_service_account_info(
        info,
        scopes=["https://www.googleapis.com/auth/drive.readonly"],
    )
    return project_id, bq_creds, drive_creds, info.get("client_email", "")


def listar_arquivos_drive_api(drive_service, folder_id: str) -> list[dict]:
    """Lista recursivamente arquivos .xlsx e .txt na pasta do Google Drive."""
    encontrados = []
    fila = [folder_id]
    visitados = set()

    while fila:
        atual = fila.pop(0)
        if atual in visitados:
            continue
        visitados.add(atual)

        page_token = None
        while True:
            resp = (
                drive_service.files()
                .list(
                    q=f"'{atual}' in parents and trashed = false",
                    fields="nextPageToken, files(id, name, mimeType, size, modifiedTime)",
                    pageSize=1000,
                    supportsAllDrives=True,
                    includeItemsFromAllDrives=True,
                    pageToken=page_token,
                )
                .execute()
            )
            for item in resp.get("files", []):
                nome = item.get("name", "")
                if nome.startswith("~$"):
                    continue
                if item.get("mimeType") == "application/vnd.google-apps.folder":
                    if nome != "_Cache_2026":
                        fila.append(item["id"])
                else:
                    encontrados.append(item)
            page_token = resp.get("nextPageToken")
            if not page_token:
                break

    return encontrados


def baixar_arquivo_drive_api(drive_service, file_id: str, destino: str) -> None:
    from googleapiclient.http import MediaIoBaseDownload

    req = drive_service.files().get_media(fileId=file_id, supportsAllDrives=True)
    with open(destino, "wb") as fh:
        downloader = MediaIoBaseDownload(fh, req, chunksize=16 * 1024 * 1024)
        done = False
        while not done:
            _, done = downloader.next_chunk()


def listar_arquivos_publico_gdown(folder_id: str, temp_dir: str) -> list[dict]:
    """Fallback caso a pasta do Drive esteja pública sem permissão da Service Account."""
    import gdown

    url = f"https://drive.google.com/drive/folders/{folder_id}"
    logger.info("Tentando listagem pública via gdown para %s...", url)
    caminhos = gdown.download_folder(
        url=url,
        output=temp_dir,
        quiet=False,
        use_cookies=False,
        remaining_ok=True,
    )
    itens = []
    for p in caminhos or []:
        if os.path.isfile(p) and not os.path.basename(p).startswith("~$"):
            itens.append({"local_path": p, "name": os.path.basename(p), "size": os.path.getsize(p)})
    return itens


def extrair_metadados_txt(nome_arquivo: str):
    """Extrai (ano_num, mes_num, mes_canonico, mes_abrev, data_ref) do nome do TXT Senatran."""
    sem_ext = os.path.splitext(nome_arquivo)[0]
    partes_rev = list(reversed(sem_ext.split("_")))

    mes_num = None
    for p in partes_rev:
        chave = p.strip().lower()
        if chave in MAPA_MESES:
            mes_num = MAPA_MESES[chave]
            break

    ano_num = None
    for p in partes_rev:
        tok = p.strip()
        if len(tok) == 4 and tok.isdigit():
            ano_num = int(tok)
            break

    if not ano_num or not mes_num:
        return None

    return {
        "ano_num": ano_num,
        "mes_num": mes_num,
        "mes": MES_CANONICO[mes_num],
        "mes_abrev": MES_ABREV[mes_num],
        "data_ref": date(ano_num, mes_num, 1),
        "ordem": ano_num * 100 + mes_num,
    }


def faixa_ano_info(ano_str: str) -> tuple[str, int]:
    s = str(ano_str or "").strip()
    if not s.isdigit():
        return "N/I", 99
    ano = int(s)
    if ano < 1900 or ano > 2026:
        return "N/I", 99
    if ano <= 2000:
        return "≤2000", 1
    if ano <= 2010:
        return "01-10", 2
    if ano <= 2015:
        return "11-15", 3
    if ano <= 2019:
        return "16-19", 4
    if ano <= 2023:
        return "20-23", 5
    if ano == 2024:
        return "2024", 6
    if ano == 2025:
        return "2025", 7
    return "2026", 8


def parse_int(val) -> int:
    s = str(val or "").strip()
    if not s:
        return 0
    try:
        return int(float(s))
    except ValueError:
        return 0


def processar_txt_frota(caminho_txt: str, meta: dict, eh_mais_recente: bool):
    """Lê TXT Senatran em streaming: extrai safra do ano corrente e (se último mês) agrega Frota Total Atual."""
    ano_alvo = str(meta["ano_num"])
    linhas_frota = []
    agg_atual = defaultdict(int) if eh_mais_recente else None

    with open(caminho_txt, "r", encoding="utf-8-sig", errors="replace", newline="") as f:
        reader = csv.reader(f, delimiter=";")
        header = next(reader, None)
        if not header:
            return linhas_frota, agg_atual

        for row in reader:
            if len(row) < 5:
                continue
            uf, municipio, marca_modelo, ano_fab, qtd_raw = (
                row[0].strip(),
                row[1].strip(),
                row[2].strip(),
                row[3].strip(),
                row[4],
            )
            qtd = parse_int(qtd_raw)

            if ano_fab == ano_alvo:
                linhas_frota.append(
                    (
                        meta["mes"],
                        meta["mes_num"],
                        meta["mes_abrev"],
                        meta["data_ref"],
                        uf,
                        municipio,
                        marca_modelo,
                        ano_fab,
                        qtd,
                        f"{uf}{municipio}",
                    )
                )

            if eh_mais_recente:
                agg_atual[(uf, marca_modelo, ano_fab)] += qtd

    return linhas_frota, agg_atual


def carregar_dataframe_bq(
    client: bigquery.Client,
    df: pd.DataFrame,
    table_id: str,
    schema: list[bigquery.SchemaField] | None = None,
):
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        schema=schema,
    )
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()
    tabela = client.get_table(table_id)
    logger.info(
        "BigQuery OK -> %s | %s linhas | %.2f MB",
        table_id,
        f"{tabela.num_rows:,}",
        (tabela.num_bytes or 0) / (1024 * 1024),
    )


def encontrar_coluna(df: pd.DataFrame, *candidatos: str) -> str | None:
    mapa = {norm_str(c): c for c in df.columns}
    for cand in candidatos:
        k = norm_str(cand)
        if k in mapa:
            return mapa[k]
    return None


def processar_e_subir_excels(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    arquivos_excel: dict[str, str],
):
    # 1. Base_Fenabrave
    if "fenabrave_ranking_automoveis_mensal.xlsx" in arquivos_excel:
        path = arquivos_excel["fenabrave_ranking_automoveis_mensal.xlsx"]
        logger.info("Lendo Base_Fenabrave de %s...", os.path.basename(path))
        df = pd.read_excel(path, sheet_name="Base_Fenabrave")
        cols_map = {
            encontrar_coluna(df, "Data Referência", "Data Referencia"): "data_referencia",
            encontrar_coluna(df, "Ano"): "ano",
            encontrar_coluna(df, "Mês Num", "Mes Num"): "mes_num",
            encontrar_coluna(df, "Mês", "Mes"): "mes",
            encontrar_coluna(df, "Período", "Periodo"): "periodo",
            encontrar_coluna(df, "Tipo Veiculos"): "tipo_veiculos",
            encontrar_coluna(df, "Canal"): "canal",
            encontrar_coluna(df, "Marca"): "marca",
            encontrar_coluna(df, "Modelo"): "modelo",
            encontrar_coluna(df, "Marca / Modelo"): "marca_modelo",
            encontrar_coluna(df, "Tipo Combustivel"): "tipo_combustivel",
            encontrar_coluna(df, "Grupo Combustivel"): "grupo_combustivel",
            encontrar_coluna(df, "Emplacamentos"): "emplacamentos",
            encontrar_coluna(df, "Subtipo"): "subtipo",
        }
        cols_validas = {k: v for k, v in cols_map.items() if k is not None}
        df = df[list(cols_validas.keys())].rename(columns=cols_validas)
        for c_dt in ("data_referencia", "periodo"):
            if c_dt in df.columns:
                df[c_dt] = pd.to_datetime(df[c_dt], errors="coerce").dt.date
        for c_int in ("ano", "mes_num", "emplacamentos"):
            if c_int in df.columns:
                df[c_int] = pd.to_numeric(df[c_int], errors="coerce").fillna(0).astype("int64")
        for c_str in df.columns:
            if c_str not in ("data_referencia", "periodo", "ano", "mes_num", "emplacamentos"):
                df[c_str] = df[c_str].fillna("").astype(str)
        carregar_dataframe_bq(client, df, f"{project_id}.{dataset_id}.Base_Fenabrave")

    # 2. Base Higienizada
    if "veiculos_cadastro_higienizado.xlsx" in arquivos_excel:
        path = arquivos_excel["veiculos_cadastro_higienizado.xlsx"]
        logger.info("Lendo Base Higienizada de %s...", os.path.basename(path))
        df = pd.read_excel(path, sheet_name="Base Higienizada")
        cols_map = {
            encontrar_coluna(df, "Registro Original ID"): "registro_original_id",
            encontrar_coluna(df, "Tipo 1"): "tipo_1",
            encontrar_coluna(df, "Tipo 2"): "tipo_2",
            encontrar_coluna(df, "Marca"): "marca",
            encontrar_coluna(df, "Modelo"): "modelo",
            encontrar_coluna(df, "Count ID"): "count_id",
            encontrar_coluna(df, "Alterado"): "alterado",
        }
        cols_validas = {k: v for k, v in cols_map.items() if k is not None}
        df = df[list(cols_validas.keys())].rename(columns=cols_validas)
        if "count_id" in df.columns:
            df["count_id"] = pd.to_numeric(df["count_id"], errors="coerce").fillna(0).astype("int64")
        for c_str in ("registro_original_id", "tipo_1", "tipo_2", "marca", "modelo", "alterado"):
            if c_str in df.columns:
                df[c_str] = df[c_str].fillna("").astype(str)
        if "tipo_2" in df.columns:
            df["tipo_2"] = df["tipo_2"].str.upper()
        carregar_dataframe_bq(client, df, f"{project_id}.{dataset_id}.Dim_Base_Higienizada")

    # 3. Modelos e Combustíveis
    if "marca modelo com combustivel.xlsx" in arquivos_excel:
        path = arquivos_excel["marca modelo com combustivel.xlsx"]
        logger.info("Lendo Modelos e Combustíveis de %s...", os.path.basename(path))
        df = pd.read_excel(path, sheet_name="Modelos e Combustíveis")
        cols_map = {
            encontrar_coluna(df, "Marca Modelo"): "marca_modelo",
            encontrar_coluna(df, "Tipo de Combustível", "Tipo de Combustivel"): "tipo_combustivel",
            encontrar_coluna(df, "% de Certeza"): "pct_certeza",
            encontrar_coluna(df, "Categoria"): "categoria",
            encontrar_coluna(df, "Origem"): "origem",
            encontrar_coluna(df, "Marca"): "marca",
            encontrar_coluna(df, "Grupo Combustivel"): "grupo_combustivel",
        }
        cols_validas = {k: v for k, v in cols_map.items() if k is not None}
        df = df[list(cols_validas.keys())].rename(columns=cols_validas)
        if "pct_certeza" in df.columns:
            df["pct_certeza"] = pd.to_numeric(df["pct_certeza"], errors="coerce").fillna(0.0).astype("float64")
        for c_str in df.columns:
            if c_str != "pct_certeza":
                df[c_str] = df[c_str].fillna("").astype(str)
        carregar_dataframe_bq(client, df, f"{project_id}.{dataset_id}.Dim_Modelos_Combustiveis")

    # 4. Depara_Municipios
    if "de_para_estados_municipios.xlsx" in arquivos_excel:
        path = arquivos_excel["de_para_estados_municipios.xlsx"]
        logger.info("Lendo Depara_Municipios de %s...", os.path.basename(path))
        df = pd.read_excel(path, sheet_name="Depara_Municipios")
        if encontrar_coluna(df, "Estado") is None and len(df) > 0:
            # Caso a primeira linha contenha os cabeçalhos reais (como no Power Query)
            df.columns = [str(x).strip() for x in df.iloc[0]]
            df = df.iloc[1:].reset_index(drop=True)
        cols_map = {
            encontrar_coluna(df, "Estado"): "estado",
            encontrar_coluna(df, "ID", "ID Estados e Municipios"): "id_estados_municipios",
            encontrar_coluna(df, "Municipio", "Município"): "municipio",
            encontrar_coluna(df, "UF"): "uf",
            encontrar_coluna(df, "Tipo Municipio", "Tipo Município"): "tipo_municipio",
            encontrar_coluna(df, "Regionais"): "regionais",
        }
        cols_validas = {k: v for k, v in cols_map.items() if k is not None}
        df = df[list(cols_validas.keys())].rename(columns=cols_validas)
        for c_str in df.columns:
            df[c_str] = df[c_str].fillna("").astype(str)
        carregar_dataframe_bq(client, df, f"{project_id}.{dataset_id}.Dim_Depara_Municipios")


def main() -> int:
    folder_id = (os.environ.get("GDRIVE_FOLDER_ID") or DEFAULT_GDRIVE_FOLDER_ID).strip()
    dataset_id = (os.environ.get("DATASET_ID") or DEFAULT_DATASET_ID).strip()

    project_id, bq_creds, drive_creds, sa_email = carregar_credenciais_gcp()
    logger.info("Projeto BigQuery: %s | Dataset: %s | Drive Folder: %s", project_id, dataset_id, folder_id)

    bq_client = bigquery.Client(project=project_id, credentials=bq_creds)
    dataset_ref = bigquery.Dataset(f"{project_id}.{dataset_id}")
    dataset_ref.location = os.environ.get("BQ_LOCATION", "US")
    bq_client.create_dataset(dataset_ref, exists_ok=True)

    from googleapiclient.discovery import build

    drive_service = build("drive", "v3", credentials=drive_creds, cache_discovery=False)

    modo_publico = False
    try:
        itens_drive = listar_arquivos_drive_api(drive_service, folder_id)
    except Exception as e:
        logger.warning("Drive API falhou (%s). Tentando modo público via gdown...", e)
        itens_drive = []

    with tempfile.TemporaryDirectory(prefix="veiculos_drive_") as tmpdir:
        if not itens_drive:
            logger.warning(
                "Nenhum arquivo listado via Drive API (confirme se a pasta %s foi compartilhada com %s). Tentando gdown...",
                folder_id,
                sa_email,
            )
            itens_drive = listar_arquivos_publico_gdown(folder_id, tmpdir)
            modo_publico = True

        if not itens_drive:
            raise RuntimeError(
                f"Nenhum arquivo encontrado na pasta do Google Drive ({folder_id}). "
                f"Compartilhe a pasta como Leitor com {sa_email} ou como 'Qualquer pessoa com o link'."
            )

        # Separa Excel relevantes e deduplica TXTs por nome normalizado
        excels_map = {}
        txts_map = {}
        for item in itens_drive:
            nome = item["name"]
            chave = norm_str(nome)
            if chave in EXCEL_ALVOS:
                excels_map[chave] = item
            elif nome.upper().endswith(".TXT"):
                meta = extrair_metadados_txt(nome)
                if meta:
                    txts_map[chave] = (item, meta)

        logger.info("Encontrados %d Excels alvo e %d arquivos TXT válidos.", len(excels_map), len(txts_map))

        # 1) Baixa e processa os Excels
        arquivos_excel_locais = {}
        for chave, item in excels_map.items():
            if modo_publico:
                arquivos_excel_locais[chave] = item["local_path"]
            else:
                dest = os.path.join(tmpdir, item["name"])
                logger.info("Baixando Excel: %s", item["name"])
                baixar_arquivo_drive_api(drive_service, item["id"], dest)
                arquivos_excel_locais[chave] = dest

        processar_e_subir_excels(bq_client, project_id, dataset_id, arquivos_excel_locais)

        # 2) Processa os TXTs um a um (streaming para não lotar disco/RAM)
        if txts_map:
            txts_ordenados = sorted(txts_map.values(), key=lambda x: x[1]["ordem"])
            ordem_mais_recente = txts_ordenados[-1][1]["ordem"]

            todas_linhas_frota = []
            agg_atual_final = None
            data_ref_atual = None

            for item, meta in txts_ordenados:
                eh_recente = meta["ordem"] == ordem_mais_recente
                if modo_publico:
                    local_txt = item["local_path"]
                else:
                    local_txt = os.path.join(tmpdir, item["name"])
                    logger.info("Baixando TXT (%04d-%02d): %s", meta["ano_num"], meta["mes_num"], item["name"])
                    baixar_arquivo_drive_api(drive_service, item["id"], local_txt)

                linhas, agg_atual = processar_txt_frota(local_txt, meta, eh_recente)
                todas_linhas_frota.extend(linhas)
                logger.info("Processado %s -> %d linhas safra %d", item["name"], len(linhas), meta["ano_num"])

                if eh_recente:
                    agg_atual_final = agg_atual
                    data_ref_atual = meta["data_ref"]

                # Libera espaço em disco imediatamente após processar o TXT bruto (~1,15 GB)
                if not modo_publico and os.path.exists(local_txt):
                    os.remove(local_txt)

            if todas_linhas_frota:
                df_frota = pd.DataFrame(
                    todas_linhas_frota,
                    columns=[
                        "mes",
                        "mes_num",
                        "mes_abrev",
                        "data_referencia",
                        "uf",
                        "municipio",
                        "marca_modelo",
                        "ano_fabricacao",
                        "qtd_veiculos",
                        "id_estado_municipios",
                    ],
                )
                carregar_dataframe_bq(
                    bq_client,
                    df_frota,
                    f"{project_id}.{dataset_id}.Frota",
                    schema=[
                        bigquery.SchemaField("mes", "STRING"),
                        bigquery.SchemaField("mes_num", "INT64"),
                        bigquery.SchemaField("mes_abrev", "STRING"),
                        bigquery.SchemaField("data_referencia", "DATE"),
                        bigquery.SchemaField("uf", "STRING"),
                        bigquery.SchemaField("municipio", "STRING"),
                        bigquery.SchemaField("marca_modelo", "STRING"),
                        bigquery.SchemaField("ano_fabricacao", "STRING"),
                        bigquery.SchemaField("qtd_veiculos", "INT64"),
                        bigquery.SchemaField("id_estado_municipios", "STRING"),
                    ],
                )

            if agg_atual_final:
                linhas_atual = []
                for (uf, marca_modelo, ano_fab), qtd in agg_atual_final.items():
                    regiao = MAPA_REGIOES.get(uf.strip().upper(), "Sem Informação")
                    faixa, ord_faixa = faixa_ano_info(ano_fab)
                    linhas_atual.append(
                        (
                            data_ref_atual,
                            uf,
                            regiao,
                            marca_modelo,
                            ano_fab,
                            faixa,
                            ord_faixa,
                            qtd,
                        )
                    )
                df_atual = pd.DataFrame(
                    linhas_atual,
                    columns=[
                        "data_referencia",
                        "uf",
                        "regiao",
                        "marca_modelo",
                        "ano_fabricacao",
                        "faixa_ano",
                        "ordem_faixa_ano",
                        "qtd_veiculos",
                    ],
                )
                carregar_dataframe_bq(
                    bq_client,
                    df_atual,
                    f"{project_id}.{dataset_id}.Frota_Total_Atual",
                    schema=[
                        bigquery.SchemaField("data_referencia", "DATE"),
                        bigquery.SchemaField("uf", "STRING"),
                        bigquery.SchemaField("regiao", "STRING"),
                        bigquery.SchemaField("marca_modelo", "STRING"),
                        bigquery.SchemaField("ano_fabricacao", "STRING"),
                        bigquery.SchemaField("faixa_ano", "STRING"),
                        bigquery.SchemaField("ordem_faixa_ano", "INT64"),
                        bigquery.SchemaField("qtd_veiculos", "INT64"),
                    ],
                )

    logger.info("Pipeline Veículos (Drive -> BigQuery) concluído com sucesso em %s BRT!", datetime.now(BRT_TZ).strftime("%d/%m/%Y %H:%M:%S"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
