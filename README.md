# Binance Streaming

Pipeline de trades e ticker da Binance em tempo real. O projeto resolve a ingestão
contínua e a persistência de eventos para consulta operacional no MongoDB Atlas e
análise histórica em camadas Bronze, Silver e Gold no ADLS/Databricks.

## Arquitetura

O diagrama Mermaid abaixo resume os dois caminhos de dados e a observabilidade.
A fonte Mermaid também está em [docs/diagrams/arquitetura.md](docs/diagrams/arquitetura.md).

```mermaid
flowchart LR
    Binance["Binance WebSocket<br/>trades e ticker"] --> Producer["producer/app.py"]
    Producer --> Kafka[("Kafka<br/>binance.trades<br/>binance.ticker")]

    Kafka --> Connect["Kafka Connect<br/>MongoDB Sink"]
    Connect --> Atlas[("MongoDB Atlas<br/>trades e ticker")]

    Kafka --> Spark["Spark Structured Streaming"]
    Spark --> Bronze[("ADLS Gen2<br/>Bronze Delta")]
    Bronze --> Silver[("ADLS Gen2<br/>Silver Delta")]
    Silver --> Gold["Databricks Gold<br/>OHLC de 1 minuto"]
    Gold --> GoldADLS[("ADLS Gen2<br/>gold/ohlc_1m")]
    Gold --> UnityCatalog[("Unity Catalog<br/>workspace.binance_gold.ohlc_1m")]
    UnityCatalog --> Queries["Consultas SQL<br/>databricks/dashboards/queries.sql"]

    Kafka -.-> Exporter["kafka-exporter"]
    Exporter -.-> Prometheus["Prometheus"]
    Prometheus -.-> Grafana["Grafana"]

    classDef external fill:#E3F2FD,stroke:#1565C0,color:#0D47A1,stroke-width:2px
    classDef ingest fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20,stroke-width:2px
    classDef integration fill:#E1F5FE,stroke:#039BE5,color:#01579B,stroke-width:2px
    classDef kafka fill:#FFF3E0,stroke:#EF6C00,color:#E65100,stroke-width:2px
    classDef medallion fill:#ECEFF1,stroke:#607D8B,color:#263238,stroke-width:2px
    classDef gold fill:#FFF8E1,stroke:#F9A825,color:#F57F17,stroke-width:2px
    classDef monitoring fill:#F3E5F5,stroke:#8E24AA,color:#4A148C,stroke-width:2px

    class Binance,Atlas external
    class Producer,Spark ingest
    class Kafka kafka
    class Connect integration
    class Bronze,Silver medallion
    class Gold,GoldADLS,UnityCatalog,Queries gold
    class Exporter,Prometheus,Grafana monitoring
```

### Fluxo de dados

1. `producer/` abre um WebSocket da Binance e publica trades e ticker nos tópicos
   Kafka configurados por `TOPIC_TRADES` e `TOPIC_TICKER`.
2. Kafka Connect lê esses tópicos e grava no MongoDB usando as configurações
   `connectors/mongo-sink-*.json`. A URI fica em
   `connectors/secrets/mongo.properties`.
3. Em paralelo, o código Spark Structured Streaming implementa o consumo de Kafka,
   Bronze e Silver. O Compose local força `ADLS_WRITES_ENABLED=false`; portanto,
   essa execução não grava no ADLS por padrão. O Job Gold lê a Silver já existente.
4. Após o merge para `main`, o workflow publica o bundle e executa o Job Gold.
   Ele lê `silver/trades` no ADLS, calcula candles OHLC de 1 minuto e faz upsert
   em `workspace.binance_gold.ohlc_1m` e em `gold/ohlc_1m` no ADLS.
5. As consultas de `databricks/dashboards/queries.sql` usam a tabela Gold. O
   dashboard provisionado do Grafana exibe métricas do Kafka/exporter.

### Por que MongoDB?

O MongoDB foi incluído como uma camada operacional separada do data lake,
preparando o projeto para uma futura API externa ou outra aplicação que precise
consultar eventos recentes sem ler arquivos Delta no ADLS. O sink de ticker faz
upsert por `symbol`, mantendo o estado mais recente de cada ativo; o sink de
trades usa `symbol` e `trade_id` como identidade do documento. Os dois escrevem
no banco `binance`, nas coleções `ticker` e `trades`, respectivamente.

Essa futura API/integração ainda não está implementada no repositório. Hoje, o
Kafka Connect persiste os dados no MongoDB, mas o Job Gold não os consulta: sua
fonte analítica é `silver/trades` no ADLS.

O Job Gold reprocessa, por padrão, as últimas 24 horas. Seu agendamento Databricks
continua pausado: a execução é iniciada pelo GitHub Actions após o push/merge para
`main`. Os fluxos locais de Spark continuam com gravações no ADLS desativadas.

## Stack

| Tecnologia | Uso no projeto |
|---|---|
| Binance WebSocket | Origem de trades e ticker |
| Python 3.12, `websockets` 15.0.1, `confluent-kafka` 2.11.0 | Producer assíncrono e publicação em Kafka |
| Apache Kafka 3.9.1 | Tópicos de trades, ticker e dead-letter queue (DLQ) |
| Kafka Connect / Confluent 7.9.1 | Integração Kafka com o sink do MongoDB |
| MongoDB Kafka Connector 3.1.3 | Escrita dos tópicos no MongoDB Atlas |
| Apache Spark 3.5.6, Delta Spark 3.3.2, Hadoop Azure 3.3.4 | Streaming local para Bronze/Silver no ADLS |
| Azure Data Lake Storage Gen2 | Armazenamento Delta das camadas Bronze, Silver e Gold |
| Databricks Asset Bundles e Unity Catalog | Deploy do Job e tabela Gold |
| `deltalake` 1.1.0 | Leitura Silver e escrita Gold pelo Job Databricks |
| Prometheus 3.5.0, kafka-exporter 1.9.0 | Coleta de métricas e regras de alerta |
| Grafana 12.0.2 | Dashboard de monitoramento provisionado |
| Docker Compose | Execução local dos serviços |
| pytest 8.4.1, Ruff 0.12.7 | Testes e lint |

## Estrutura do repositório

```text
producer/                   WebSocket Binance e producer Kafka
streaming/src/pipeline/     Aplicação Spark e transformações Bronze/Silver
infra/                      Docker Compose e imagem do Kafka Connect
connectors/                 Configurações e deploy dos sinks MongoDB
monitoring/                 Configuração Prometheus, alertas e provisionamento Grafana
databricks/                 Bundle, Job Gold e consultas SQL
tests/                      Testes do pipeline e do Job Gold
docs/diagrams/              Diagrama Mermaid da arquitetura
docs/images/                Capturas do ADLS, Job e custo
.github/workflows/          CI e deploy/execução Gold no Databricks
Makefile                    Comandos para operar a stack local
```

As consultas SQL ficam em `databricks/dashboards/queries.sql`; não existe uma
pasta `dashboards/` na raiz do repositório.

## Rodar localmente do zero

### Pré-requisitos

- Docker Engine com Docker Compose v2 e o daemon em execução.
- Git, GNU Make, `curl` e `jq` no host. `curl` e `jq` são usados pelo deploy dos
  conectores.
- Acesso a um container ADLS Gen2 e a um MongoDB Atlas (ou MongoDB compatível).
- Para os testes: Python 3.12, Java 17 e acesso para baixar dependências.

### 1. Obter o projeto e configurar o ambiente

```bash
git clone https://github.com/Jose-Duque/binance-streaming.git
cd binance-streaming
cp .env.example .env
```

Edite `.env` e substitua os valores de exemplo:

| Variável | Valor esperado |
|---|---|
| `ADLS_ACCOUNT_NAME`, `ADLS_ACCOUNT_KEY`, `ADLS_CONTAINER` | Storage account, chave e container ADLS Gen2 |
| `KAFKA_CLUSTER_ID` | UUID gerado pelo comando abaixo |
| `TOPIC_TRADES`, `TOPIC_TICKER`, `TOPIC_DLQ` | Tópicos Kafka; mantenha os nomes compatíveis entre os serviços |
| `BINANCE_WS_URL`, `SYMBOLS` | URL base do WebSocket e símbolos, separados por vírgula |
| `STREAMING_TRIGGER` | Intervalo de processamento do Spark |
| `BRONZE_RETENTION_DAYS`, `SILVER_RETENTION_DAYS` | Retenção usada pela manutenção |
| `GRAFANA_ADMIN_PASSWORD` | Senha local do Grafana |
| `MONGO_EXPRESS_PASSWORD` | Senha local do Mongo Express, se usar esse serviço |

Gere o ID do cluster Kafka com a imagem já usada pelo Compose e copie a saída
para `KAFKA_CLUSTER_ID` em `.env`:

```bash
docker run --rm apache/kafka:3.9.1 /opt/kafka/bin/kafka-storage.sh random-uuid
```

Crie `connectors/secrets/mongo.properties` a partir do template e configure a URI
do MongoDB no formato `MONGO_URI=...`:

```bash
cp -n connectors/secrets/mongo.properties.example connectors/secrets/mongo.properties
```

O arquivo real é ignorado pelo Git; não versione credenciais. A URI já esteve
versionada, então rotacione qualquer credencial válida que tenha sido usada.
Remover o arquivo atual não apaga versões anteriores do histórico Git. O Kafka
Connect substitui o valor do sink a partir desse arquivo.

### 2. Subir a pipeline

Se o daemon Docker estiver parado em uma máquina Linux com systemd, inicie-o:

```bash
sudo systemctl start docker
```

Suba a stack completa:

```bash
make pipeline
```

Esse target inicia Kafka, Kafka Connect, Kafka UI, exporter, Prometheus e
Grafana; inicia o serviço Mongo local; aplica os conectores com
`connectors/deploy.sh`; depois inicia o serviço Spark e o producer. Como o
Compose força `ADLS_WRITES_ENABLED=false`, o processo Spark termina sem gravar
Bronze/Silver no ADLS. O sink usa a URI configurada em
`connectors/secrets/mongo.properties`.

Para reaplicar os conectores sem subir a stack, Kafka Connect já deve estar
acessível em `http://localhost:8083`:

```bash
make connectors
```

### 3. Acessar os serviços

| Serviço | Endereço |
|---|---|
| Grafana | [http://localhost:3000](http://localhost:3000), usuário `admin`, senha de `GRAFANA_ADMIN_PASSWORD` |
| Prometheus | [http://localhost:9090](http://localhost:9090) |
| Kafka UI | [http://localhost:8080](http://localhost:8080) |
| Kafka Connect REST | [http://localhost:8083](http://localhost:8083) |
| Spark UI | [http://localhost:4040](http://localhost:4040), enquanto o Spark estiver ativo |
| Mongo Express | [http://localhost:8081](http://localhost:8081), se iniciado pelo target `up-mongo-local` |

O Grafana provisiona a fonte Prometheus e o dashboard **Binance Streaming** na
pasta de mesmo nome.

### 4. Comandos do Makefile

| Comando | Ação |
|---|---|
| `make up` | Sobe os serviços padrão do Compose |
| `make pipeline` | Sobe a pipeline completa, aplica conectores e inicia producer/Spark |
| `make connectors` | Aplica ou atualiza os conectores no Kafka Connect |
| `make ps` | Lista os serviços do perfil streaming |
| `make logs` | Acompanha logs de producer, Connect e Spark Streaming |
| `make streaming-start` / `make streaming-stop` | Inicia ou para os serviços do perfil streaming |
| `make up-mongo-local` | Inicia MongoDB e Mongo Express locais |
| `make down` | Para e remove os containers Compose; mantém os volumes Docker nomeados |

O Makefile não inicia nem para o daemon Docker; esse serviço é administrado pelo
sistema operacional.

Para parar a stack e, opcionalmente, o daemon Docker em Linux com systemd:

```bash
make down
sudo systemctl stop docker
```

Para impedir/habilitar o início automático do Docker nesse tipo de host:

```bash
sudo systemctl disable docker.service docker.socket
sudo systemctl enable docker.service docker.socket
```

## Testes e CI/CD

Para rodar localmente os mesmos verificadores principais do CI:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
ruff check .
pytest
```

O workflow de CI (`.github/workflows/ci.yml`) executa Ruff, pytest e validação
sintática dos scripts/configurações dos conectores em pushes e pull requests
para `develop` e `main`.

Após cada push ou merge para `main`, o workflow de CD
(`.github/workflows/cd.yml`):

1. valida e publica o bundle Databricks para o target `prod`;
2. grava um snapshot pelo SHA do commit no Volume
   `workspace.binance_gold.binance_bundle_prod` e atualiza `current/`;
3. inicia o Job `gold_ohlc_1m` com `--enable-adls-writes` e aguarda o resultado.

Essa execução processa dados e pode gerar custos de compute e armazenamento.
O Job acessa as chaves `ADLS_ACCOUNT_NAME`, `ADLS_ACCOUNT_KEY` e `ADLS_CONTAINER`
no secret scope Databricks `binance`. Configure `DATABRICKS_HOST` e
`DATABRICKS_TOKEN` nos secrets do ambiente `prod` do GitHub Actions. O schema
`workspace.binance_gold` precisa existir e as identidades de deploy/execução
precisam das permissões necessárias no Unity Catalog e no ADLS.

O workflow não inicia o pipeline Docker, não ingere novos eventos da Binance e
não altera Bronze/Silver: executa apenas o Job Gold sobre o intervalo de 24 horas
definido pelo bundle.

## Monitoramento e custo do ADLS

O Prometheus coleta métricas do próprio Prometheus e do `kafka-exporter`. As
regras em `monitoring/prometheus/rules.yml` alertam sobre ausência de trades,
lag do Mongo sink e novas mensagens na DLQ. O dashboard Grafana inclui brokers,
lag, offsets, partições e mensagens na DLQ. O producer e os serviços Kafka/Spark
precisam estar ativos para haver tráfego para observar.

Fluxo de coleta e visualização das métricas:

```mermaid
flowchart LR
    Kafka["Kafka<br/>tópicos e consumer groups"] --> Exporter["kafka-exporter<br/>:9308"]
    Exporter --> Prometheus["Prometheus<br/>:9090"]
    Prometheus --> Grafana["Grafana<br/>:3000"]
    Prometheus --> Rules["rules.yml<br/>sem trades, lag e DLQ"]
    Grafana --> Dashboard["Dashboard Binance Streaming"]
```

O Spark local recebe `ADLS_WRITES_ENABLED=false` pelo Compose; iniciar a stack
local não habilita gravações no ADLS. A execução Gold no Databricks é diferente:
o workflow de `main` passa explicitamente `--enable-adls-writes`.

Capturas existentes no repositório:

![Estrutura de pastas observada no container ADLS](docs/images/adls.png)

![Captura de custo do ADLS](docs/images/custo-adls.png)

A captura mostra o custo atual do projeto registrado no portal Azure. Esse valor
pode mudar conforme o uso e não representa uma estimativa de futuras execuções
do Job Gold.

Para aprendizagem, o custo observado neste projeto é baixo. Criar uma conta
própria no Azure e configurar um ADLS ajuda a entender na prática a Storage
Account, os containers, as permissões e a integração com o pipeline. O custo
varia conforme a região e o uso; acompanhe o portal e configure um orçamento
antes de manter recursos ativos.
