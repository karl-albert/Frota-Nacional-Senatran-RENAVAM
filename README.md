# Frota Nacional (Senatran / RENAVAM) & Emplacamentos (Fenabrave) · BigQuery ETL

Pipeline automatizado em nuvem (**GitHub Actions**) que lê as bases oficiais da pasta do **Google Drive** e grava as tabelas tratadas no **Google BigQuery** (dataset `Veiculos`).

## Tabelas geradas no BigQuery (`Veiculos`)

1. `Veiculos.Frota` — Safra do ano corrente extraída em streaming dos arquivos `.TXT` mensais do Senatran.
2. `Veiculos.Frota_Total_Atual` — Último snapshot disponível do Senatran agrupado por `UF + Marca Modelo + Ano Fabricação` (com `Região` e `Faixa Ano`).
3. `Veiculos.Base_Fenabrave` — Ranking mensal de emplacamentos (`Fenabrave_Ranking_Automoveis_Mensal.xlsx`, aba `Base_Fenabrave`).
4. `Veiculos.Dim_Base_Higienizada` — Dimensão de veículos higienizados (`Veiculos_Cadastro_Higienizado.xlsx`).
5. `Veiculos.Dim_Modelos_Combustiveis` — Mapeamento de combustível (`Marca Modelo com Combustivel.xlsx`).
6. `Veiculos.Dim_Depara_Municipios` — De/Para de municípios e regionais (`De_Para_Estados_Municipios.xlsx`).

## Configuração no GitHub (`Settings → Secrets and variables → Actions`)

### Secrets
- **`GCP_SA_KEY`**: JSON da Service Account do Google Cloud (com permissão no BigQuery e, preferencialmente, com acesso de **Leitor** na pasta do Google Drive).
- **`GCP_PROJECT_ID`** *(opcional)*: se não for informado, usa o `project_id` de dentro do `GCP_SA_KEY`.

### Variables *(opcionais)*
- **`GDRIVE_FOLDER_ID`**: padrão `1PAYZ2VAqckhzVJreg9qhjcIyyUHVgRa9`.
- **`DATASET_ID`**: padrão `Veiculos`.

## Permissão no Google Drive
- Compartilhe a pasta `1PAYZ2VAqckhzVJreg9qhjcIyyUHVgRa9` como **Leitor** com o `client_email` da sua Service Account (recomendado), **ou** deixe o compartilhamento como *Qualquer pessoa com o link (Leitor)*.
- Certifique-se de que a **Google Drive API** está ativada no projeto do GCP da Service Account.
