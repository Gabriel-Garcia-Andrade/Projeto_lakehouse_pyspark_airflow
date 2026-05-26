# Projeto Lakehouse com PySpark e Airflow

Este projeto implementa um pipeline de dados utilizando **PySpark** e **Apache Airflow**, seguindo uma arquitetura em camadas: **Landing, Bronze, Silver e Gold**.

O objetivo é ler arquivos JSON da camada Landing, transformar os dados em Parquet na camada Bronze, tratar os nomes das colunas na camada Silver e gerar uma visão analítica na camada Gold com informações de pedidos por cidade e estado.

---

## Estrutura do Projeto

```text
projeto_lakehouse/
├── landing/
│   ├── customers.json
│   ├── orders.json
│   └── order_item.json
├── bronze/
│   ├── bronze_customers.py
│   ├── bronze_orders.py
│   └── bronze_order_item.py
├── silver/
│   ├── silver_customers.py
│   ├── silver_orders.py
│   └── silver_order_item.py
├── gold/
│   └── gold.py
├── dags/
│   └── dag_lakehouse.py
├── README.md
└── .gitignore
```

A pasta `projeto_lakehouse` contém os scripts do projeto, a DAG do Airflow e os arquivos JSON de entrada utilizados na camada Landing.

---

## Estrutura do Ambiente Local

Além da pasta do projeto, foram utilizadas outras pastas no ambiente local:

```text
~/
├── projeto_lakehouse/   # scripts do projeto e arquivos JSON de entrada
├── lakehouse/           # dados processados pelo pipeline
├── airflow/             # configuração local do Airflow
└── airflow_venv/        # ambiente virtual do Airflow
```

- `projeto_lakehouse`: contém os códigos PySpark, a DAG e os arquivos JSON de entrada.
- `lakehouse`: contém as saídas processadas nas camadas Bronze, Silver e Gold.
- `airflow`: contém arquivos internos do Airflow, como `airflow.cfg`, `airflow.db`, `logs/` e `dags/`.
- `airflow_venv`: ambiente virtual Python usado para instalar e executar o Airflow.

> O símbolo `~` representa a pasta home do usuário Linux.  
> Exemplo: `~/lakehouse` equivale a `/home/<usuario>/lakehouse`.

---

## Estrutura do Lakehouse

Os dados processados são armazenados fora da pasta do projeto, no diretório:

```text
~/lakehouse/
├── landing/
├── bronze/
├── silver/
└── gold/
```

A pasta `landing` recebe os arquivos JSON de entrada.

As pastas `bronze`, `silver` e `gold` são geradas durante a execução dos scripts PySpark.

---

## Dados de Entrada

Os arquivos JSON de entrada estão na pasta `landing/` do projeto:

```text
projeto_lakehouse/landing/
├── customers.json
├── orders.json
└── order_item.json
```

Antes de executar o pipeline, copie os arquivos para a camada Landing do lakehouse:

```bash
mkdir -p ~/lakehouse/landing

cp ~/projeto_lakehouse/landing/*.json ~/lakehouse/landing/
```

As camadas `bronze`, `silver` e `gold` não precisam ser copiadas manualmente, pois são criadas automaticamente pelos scripts PySpark.

---

## Tecnologias Utilizadas

- Linux
- Python 3.10
- Apache Spark / PySpark
- Apache Airflow
- Git e GitHub

---

## Instalação e Configuração do Airflow

### Atualizar o sistema

```bash
sudo apt update
sudo apt upgrade
```

### Instalar Python e dependências

```bash
sudo apt install python3.10 python3.10-venv python3.10-dev
```

### Criar e ativar o ambiente virtual

```bash
python3.10 -m venv airflow_venv
source ~/airflow_venv/bin/activate
```

### Configurar o Airflow

```bash
export AIRFLOW_HOME=~/airflow
```

### Instalar o Apache Airflow

```bash
export AIRFLOW_VERSION=2.9.0

export PYTHON_VERSION="$(python --version | cut -d ' ' -f 2 | cut -d '.' -f 1-2)"

export CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow>=2.9.0" --constraint "${CONSTRAINT_URL}"
```

### Inicializar o banco do Airflow

```bash
airflow db init
```

### Criar usuário administrador

```bash
airflow users create \
  --username admin \
  --firstname Nome \
  --lastname Sobrenome \
  --role Admin \
  --email email@exemplo.com
```

---

## Execução do Airflow

Em um terminal, iniciar o webserver:

```bash
source ~/airflow_venv/bin/activate
airflow webserver --port 8080
```

Em outro terminal, iniciar o scheduler:

```bash
source ~/airflow_venv/bin/activate
airflow scheduler
```

Acessar a interface:

```text
http://localhost:8080
```

---

## DAG do Projeto

A DAG utilizada pelo Airflow fica em:

```text
~/airflow/dags/dag_lakehouse.py
```

Uma cópia da DAG também está no projeto:

```text
~/projeto_lakehouse/dags/dag_lakehouse.py
```

A DAG executa os scripts na seguinte ordem:

```text
bronze_customers      → silver_customers
bronze_orders         → silver_orders
bronze_order_item     → silver_order_item

silver_customers
silver_orders         → gold_vendas_por_localidade
silver_order_item
```

Fluxo geral:

```text
Landing → Bronze → Silver → Gold
```

---

## Camada Bronze

A camada Bronze lê os arquivos JSON da camada Landing e grava os dados em formato Parquet.

Saídas esperadas:

```text
~/lakehouse/bronze/customers
~/lakehouse/bronze/orders
~/lakehouse/bronze/order_item
```

---

## Camada Silver

A camada Silver lê os dados da Bronze, remove os prefixos dos nomes das colunas e grava novamente em Parquet.

Exemplo de transformação:

```text
customer_id      → id
customer_city    → city
customer_state   → state
```

Saídas esperadas:

```text
~/lakehouse/silver/customers
~/lakehouse/silver/orders
~/lakehouse/silver/order_item
```

---

## Camada Gold

A camada Gold gera uma visão analítica consolidada por cidade e estado, contendo:

```text
city
state
quantidade_pedidos
valor_total_pedidos
```

A regra considerada foi utilizar apenas pedidos que possuem itens associados na tabela `order_item`.

Relacionamentos utilizados:

```text
customers.id = orders.customer_id
orders.id = order_item.order_id
```

A quantidade de pedidos foi calculada com base nos pedidos distintos que possuem itens, evitando duplicidade quando um mesmo pedido possui mais de um item.

O valor total dos pedidos foi calculado a partir da soma da coluna `subtotal` da tabela `order_item`.

Saída esperada:

```text
~/lakehouse/gold/vendas_por_localidade
```

---

## Execução Manual dos Scripts

Antes da execução, garanta que os arquivos JSON estejam em:

```text
~/lakehouse/landing/
```

### Bronze

```bash
spark-submit ~/projeto_lakehouse/bronze/bronze_customers.py
spark-submit ~/projeto_lakehouse/bronze/bronze_orders.py
spark-submit ~/projeto_lakehouse/bronze/bronze_order_item.py
```

### Silver

```bash
spark-submit ~/projeto_lakehouse/silver/silver_customers.py
spark-submit ~/projeto_lakehouse/silver/silver_orders.py
spark-submit ~/projeto_lakehouse/silver/silver_order_item.py
```

### Gold

```bash
spark-submit ~/projeto_lakehouse/gold/gold.py
```

---

## Execução pela DAG

Para executar pela interface do Airflow:

1. Copiar os arquivos JSON da pasta `landing/` do projeto para `~/lakehouse/landing/`.
2. Iniciar o webserver.
3. Iniciar o scheduler.
4. Acessar `localhost:8080`.
5. Ativar a DAG `dag_lakehouse`.
6. Clicar em `Trigger DAG`.

A DAG executa automaticamente as camadas na ordem correta, respeitando as dependências entre Bronze, Silver e Gold.

---

## Validação dos Resultados

Para conferir se a Gold foi criada:

```bash
ls ~/lakehouse/gold
```

Depois:

```bash
ls ~/lakehouse/gold/vendas_por_localidade
```

A saída esperada deve conter arquivos como:

```text
_SUCCESS
part-00000-...
```

Para visualizar os dados no PySpark:

```python
df_gold = spark.read.parquet("/home/<usuario>/lakehouse/gold/vendas_por_localidade")

df_gold.show(truncate=False)
df_gold.printSchema()
```

---

## Observações

- Os arquivos JSON de entrada foram versionados na pasta `landing/`.
- Os dados processados nas camadas Bronze, Silver e Gold não foram versionados no GitHub.
- O repositório contém os scripts do projeto, a DAG do Airflow e os arquivos de entrada.
- A pasta `lakehouse` fica fora do repositório, pois contém os dados processados pelo pipeline.
- A pasta `airflow` fica fora do repositório, pois contém arquivos internos do Airflow.
- A pasta `airflow_venv` fica fora do repositório, pois contém o ambiente virtual.
- O modo `overwrite` foi utilizado para permitir reexecução dos scripts sem duplicar dados.
- A DAG foi testada com sucesso no Airflow, executando o fluxo completo Bronze, Silver e Gold.