```mermaid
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
        EXPORTER["kafka-exporter<br/>:9308"]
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
    KAFKA -->|"métricas Kafka"| EXPORTER
    EXPORTER -->|"scrape"| PROM
    TESTS -.->|"valida lógica"| TRANS & GOLD
    CICD -.->|"deploy"| BUNDLE & INFRA 

    classDef external fill:#E3F2FD,stroke:#1565C0,color:#0D47A1,stroke-width:2px
    classDef config fill:#F5F5F5,stroke:#616161,color:#212121
    classDef ingest fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20,stroke-width:2px
    classDef kafka fill:#FFF3E0,stroke:#EF6C00,color:#E65100,stroke-width:2px
    classDef streaming fill:#E0F2F1,stroke:#00897B,color:#004D40,stroke-width:2px
    classDef bronze fill:#FBE9E7,stroke:#D84315,color:#BF360C,stroke-width:2px
    classDef silver fill:#ECEFF1,stroke:#607D8B,color:#263238,stroke-width:2px
    classDef gold fill:#FFF8E1,stroke:#F9A825,color:#F57F17,stroke-width:2px
    classDef monitoring fill:#F3E5F5,stroke:#8E24AA,color:#4A148C,stroke-width:2px
    classDef serving fill:#E1F5FE,stroke:#039BE5,color:#01579B,stroke-width:2px

    class BIN external
    class ATLAS serving
    class ENV,TOOLS,TESTS,CICD config
    class P_APP,P_DOCKER ingest
    class COMPOSE,KAFKA,KC,DEPLOY,SINKS kafka
    class S_RUN,S_APP,S_CFG,TRANS,MAINT streaming
    class BRONZE bronze
    class SILVER silver
    class BUNDLE,GOLD,DASH gold
    class EXPORTER,PROM,GRAF monitoring

    style EXT fill:#EFF6FF,stroke:#60A5FA,stroke-width:2px
    style ROOT fill:#F8FAFC,stroke:#94A3B8,stroke-width:2px
    style PROD fill:#F0FDF4,stroke:#4ADE80,stroke-width:2px
    style INFRA fill:#FFFBEB,stroke:#FBBF24,stroke-width:2px
    style STREAM fill:#F0FDFA,stroke:#2DD4BF,stroke-width:2px
    style MEDALLION fill:#F8FAFC,stroke:#64748B,stroke-width:2px
    style DBX fill:#FFFBEB,stroke:#EAB308,stroke-width:2px
    style MON fill:#FAF5FF,stroke:#C084FC,stroke-width:2px
```
