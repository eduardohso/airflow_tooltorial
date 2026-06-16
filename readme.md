# Northwind ELT Pipeline com Apache Airflow

Pipeline de dados que extrai informações do banco de dados Northwind (PostgreSQL), combina com dados de um arquivo CSV externo, carrega tudo em um banco SQLite e calcula o valor total de vendas por dia.

## Visão Geral do Pipeline

```
PostgreSQL (Northwind) ──► Filesystem ──► SQLite ──► final_output.txt
CSV (order_details)    ──►          ──►
```

As tasks executam na seguinte ordem:

1. `extract_postgres` - Extrai a tabela `orders` do PostgreSQL para CSV no filesystem
2. `load_postgres` - Carrega o CSV de `orders` no SQLite
3. `load_csv` - Carrega o arquivo `order_details.csv` no SQLite
4. `run_sales_query_task` - Executa query de vendas por dia e salva em `final_output.txt`

## Fonte dos Dados

Os arquivos de dados não estão versionados neste repositório. Antes de rodar o projeto, baixe-os manualmente do repositório original:

[https://github.com/techindicium/code-challenge/tree/main/data](https://github.com/techindicium/code-challenge/tree/main/data)

Após o download, coloque os arquivos na pasta `data/` do projeto:

- `northwind.sql` - script de criação e população do banco Northwind
- `order_details.csv` - dados de itens de pedidos provenientes de sistema externo

## Pré-requisitos

- Docker
- Docker Compose

## Estrutura do Projeto

```
challenge_airflow/
├── dags/
│   └── elt_dag.py
├── data/
│   ├── northwind.sql       <- baixar manualmente (link acima)
│   └── order_details.csv   <- baixar manualmente (link acima)
├── output/
│   └── final_output.txt
├── logs/
├── plugins/
├── config/
├── .env
├── .gitignore
└── docker-compose.yaml
```

## Configuração

### 1. Variáveis de ambiente

Crie um arquivo `.env` na raiz do projeto com o seguinte conteúdo:

```env
AIRFLOW_UID=50000
FERNET_KEY=<gere com o comando abaixo>
AIRFLOW__API_AUTH__JWT_SECRET=<string longa e aleatória>
NORTHWIND_USER=<usuario_do_banco>
NORTHWIND_PASSWORD=<senha_do_banco>
POSTGRES_USER=<usuario_do_banco>
POSTGRES_PASSWORD=<senha_do_banco>
POSTGRES_DB=northwind
```

Para gerar o `FERNET_KEY`:

```bash
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 2. Permissões das pastas

```bash
sudo chown -R 50000:0 ~/challenge_airflow/
sudo chmod -R 775 ~/challenge_airflow/
```

### 3. Subir o ambiente

```bash
docker-compose up -d
```

Aguarde todos os containers subirem. Você pode verificar com:

```bash
docker-compose ps
```

### 4. Criar a Connection do PostgreSQL no Airflow

Acesse `http://localhost:8080` com as credenciais padrão (`airflow` / `airflow`).

Vá em `Admin > Connections > +` e preencha:

| Campo | Valor |
|---|---|
| Connection Id | `db` |
| Connection Type | `Postgres` |
| Host | `northwind` |
| Database | `northwind` |
| Login | valor de `NORTHWIND_USER` do `.env` |
| Password | valor de `NORTHWIND_PASSWORD` do `.env` |
| Port | `5432` |

## Executando a DAG

Na UI do Airflow em `http://localhost:8080`, localize a DAG `NorthwindELT`, ative-a e clique em `Trigger DAG`.

O resultado final será salvo em `output/final_output.txt` com o valor total de vendas agrupado por dia.

## Dependências Python

As dependências estão configuradas via `_PIP_ADDITIONAL_REQUIREMENTS` no `docker-compose.yaml`. O provider do PostgreSQL (`apache-airflow-providers-postgres`) é necessário para a Connection funcionar.