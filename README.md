# Binance Streaming

## Gravações no ADLS desativadas por padrão

O pipeline Spark e a manutenção não iniciam sem `ADLS_WRITES_ENABLED=true`.
No Docker Compose, essa opção é fixada como `false` para os serviços Spark,
mesmo que o arquivo `.env` contenha outro valor. Assim, os containers não
criam tabelas, checkpoints ou arquivos no ADLS.

O job Gold do Databricks está pausado e também não inicia sem a opção explícita
`--enable-adls-writes`. Não inclua essa opção ao executar o job se quiser manter
o ADLS sem gravações.

Essas alterações se aplicam a novas inicializações e execuções. Para interromper
processos já ativos, pare os containers Spark e cancele qualquer execução Gold em
andamento; depois publique o bundle do Databricks para aplicar o agendamento pausado.

## Deploy do bundle no Databricks

Cada push ou merge para `main` executa `.github/workflows/cd.yml`: valida e publica
os recursos do bundle e publica seus arquivos em um Unity Catalog Volume. O Job
Gold usa o script em `current/src/gold_job.py`; o snapshot completo de cada commit
fica arquivado pelo SHA. O workflow não inicia o job Gold; os dados Bronze e Silver
existentes no ADLS não são processados por esse deploy.

O bundle cria os volumes gerenciados `workspace.binance_gold.binance_bundle_prod`
(e `workspace.binance_gold.binance_bundle_dev` quando executado manualmente em
outro branch). O schema
`workspace.binance_gold` deve existir, e as credenciais usadas pelo workflow
precisam de permissão para publicar o bundle e criar/gravar no Volume. Configure
`DATABRICKS_HOST` e `DATABRICKS_TOKEN` como secrets do GitHub Actions.

## Inicialização manual do Docker e do projeto

O Docker e seus containers não iniciam automaticamente com o sistema. Para
iniciar o Docker e o pipeline quando quiser:

```bash
sudo systemctl start docker
make pipeline
```

Para parar o projeto e o Docker:

```bash
make down
sudo systemctl stop docker
```

O Compose não controla a inicialização do daemon Docker. Nesta máquina, o
início automático foi desabilitado pelo systemd. Para aplicar essa configuração
em outra máquina Linux com systemd:

```bash
sudo systemctl disable docker.service docker.socket
```

Para reabilitar a inicialização automática do Docker:

```bash
sudo systemctl enable docker.service docker.socket
```

## Observabilidade

Para iniciar Kafka, o exporter, Prometheus e Grafana sem subir toda a pipeline:

```bash
docker compose --env-file .env -f infra/docker-compose.yml up -d kafka kafka-exporter prometheus grafana
```

Abra Prometheus em [http://localhost:9090](http://localhost:9090) e Grafana em
[http://localhost:3000](http://localhost:3000). No Grafana, entre com `admin` e
a senha definida por `GRAFANA_ADMIN_PASSWORD` no `.env`.

O dashboard provisionado **Binance Streaming** aparece na pasta **Binance
Streaming** do Grafana. A fonte Prometheus é provisionada automaticamente. Para
exibir métricas de tráfego, o producer e os demais componentes da pipeline também
precisam estar em execução.