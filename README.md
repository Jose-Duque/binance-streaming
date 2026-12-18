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