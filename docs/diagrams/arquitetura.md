flowchart TB
    %% =========================================================
    %% FONTES E DESTINOS EXTERNOS
    %% =========================================================
    subgraph EXT ["🌐 Serviços Externos"]
        BIN["Binance WebSocket API<br/>(Trades / Ticker)"]
        ATLAS[("MongoDB Atlas Cloud<br/>(URI em secrets/mongo.properties)")]
    end

    %% =========================================================
    %% CONFIGURAÇÃO RAIZ E QUALIDADE (CROSS-CUTTING)
    %% =========================================================
    subgraph ROOT ["📦 Raiz do Repositório & Qualidade"]
        ENV[".env / .env.example<br/>.gitignore"]
        TOOLS["Makefile<br/>pyproject.toml (ruff/pytest)<br/>requirements-dev.txt<br/>README.md"]
        TESTS["tests/<br/>• conftest.py<br/>• test_transformations.py<br/>• test_gold.py"]
        CICD[".github/workflows/<br/>• ci.yml<br/>• cd.yml"]
        CICD -->|"executa"| TESTS
        TOOLS -.-> TESTS
    end

    %% =========================================================
    %% INGESTÃO (PRODUCER)
    %% =========================================================
    subgraph PROD ["📡 Ingestão (producer/)"]
        P_APP["app.py<br/>WebSocket → Kafka"]
        P_DOCKER["Dockerfile<br/>requirements.txt"]
    end

    %% =========================================================
    %% INFRAESTRUTURA LOCAL & MENSAGERIA
    %% =========================================================
    subgraph INFRA ["🐳 Infraestrutura Local (infra/)"]
        COMPOSE["docker-compose.yml<br/>(sobe toda a stack)"]
       
        KAFKA[("Apache Kafka<br/>(Broker / Tópicos)")]

        subgraph CONN ["🔌 Kafka Connect + MongoDB (infra/connect/ + connectors/)"]
            KC["Dockerfile Kafka Connect<br/>+ Plugin MongoDB"]
            DEPLOY["deploy.sh<br/>(cria/atualiza via REST)"]
            SINKS["mongo-sink-trades.json<br/>mongo-sink-ticker.json"]
            DEPLOY -.->|"REST API"| KC
            SINKS -.-> KC
        end
    end

    %% =========================================================
    %% PROCESSAMENTO STREAMING (MEDALLION BRONZE / SILVER)
    %% =========================================================
    subgraph STREAM ["⚡ Spark Structured Streaming (streaming/)"]
        S_RUN["run.sh / Dockerfile<br/>(spark-submit com pacotes)"]
        S_APP["src/pipeline/app.py<br/>(entrypoint)"]
        S_CFG["config.py"]
       
        subgraph MEDALLION ["Pipeline Medallion"]
            BRONZE["bronze.py<br/>(Camada Bronze)"]
            SILVER["silver.py<br/>(Camada Silver)"]
            TRANS["transformations.py<br/>(funções puras testáveis)"]
            MAINT["maintenance.py<br/>(OPTIMIZE / VACUUM / retenção)"]
           
            BRONZE --> SILVER
            TRANS -.->|"aplica regras"| BRONZE & SILVER
            MAINT -.->|"manutenção"| BRONZE & SILVER
        end

        S_RUN --> S_APP
        S_CFG -.-> S_APP
        S_APP --> BRONZE
    end

    %% =========================================================
    %% CAMADA GOLD (DATABRICKS)
    %% =========================================================
    subgraph DBX ["🧱 Camada Analítica / Gold (databricks/)"]
        BUNDLE["databricks.yml<br/>(Asset Bundle)"]
        GOLD["src/gold_job.py<br/>(Job da Gold)"]
        DASH["dashboards/queries.sql<br/>(Consultas / Dashboards)"]
       
        BUNDLE --> GOLD --> DASH
    end

    %% =========================================================
    %% OBSERVABILIDADE
    %% =========================================================
    subgraph MON ["📊 Monitoramento (monitoring/)"]
        PROM["Prometheus<br/>• prometheus.yml<br/>• rules.yml"]
        GRAF["Grafana<br/>provisioning/datasources/prometheus.yml"]
        PROM --> GRAF
    end

    %% =========================================================
    %% FLUXOS DE DADOS PRINCIPAIS
    %% =========================================================
    COMPOSE -.->|"orquestra"| KAFKA & KC
    BIN -->|"WebSocket"| P_APP
    P_APP -->|"Produz eventos"| KAFKA

    %% Ramo 1: Sink direto para MongoDB Atlas
    KAFKA -->|"Consome tópicos"| KC
    KC -->|"mongo-sink-trades/ticker"| ATLAS

    %% Ramo 2: Streaming Spark -> Bronze/Silver -> Databricks Gold
    KAFKA -->|"Stream"| S_APP
    SILVER -->|"Disponibiliza dados"| DBX

    %% Observabilidade e Testes transversais
    KAFKA & P_APP & S_APP -.->|"métricas"| PROM
    TESTS -.->|"valida lógica"| TRANS & GOLD
    CICD -.->|"deploy"| BUNDLE & INFRA 
