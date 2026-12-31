# Trilia — processamento assíncrono de pedidos

A API em Go grava pedidos no MongoDB e aguarda a confirmação de publicação do RabbitMQ. A consulta mostra o estado persistido. O Worker consome a fila orders.processing e grava PROCESSANDO antes de simular dois segundos de trabalho e concluir o pedido como PROCESSADO.

**Uso local.** A API não autentica usuários nem verifica a titularidade dos pedidos. Não exponha o projeto diretamente à internet sem autenticação, autorização, TLS, limites de tráfego e gerenciamento de segredos. O UUID não é uma credencial.

## Execução com Docker Compose

Com Docker e o plugin Compose instalados, execute na raiz do projeto. Não é preciso instalar Go nem criar um arquivo `.env`.

```bash
docker compose up --build -d
```

Na primeira execução, aguarde o download e a inicialização dos serviços. Para conferir o ambiente, use os comandos abaixo.

```bash
docker compose config --quiet
docker compose ps
docker compose logs --tail=30
curl -i http://127.0.0.1:8080/ready
```

| Serviço | Resultado esperado |
| --- | --- |
| mongodb | healthy após autenticação do usuário da aplicação e ping |
| message_broker | healthy com nó ativo e portas internas acessíveis |
| api_service | Em execução, com HTTP 200 em /ready quando as dependências estão disponíveis |
| worker_service | Um consumidor ativo em orders.processing por instância |

Apenas a API publica uma porta no host, limitada a 127.0.0.1. Na rede do projeto, os endereços são `mongodb:27017` e `message_broker:5672`. Não há painel administrativo publicado. Para inspecionar o broker, use `docker compose exec message_broker rabbitmqctl list_users`. Os estados dos contêineres não comprovam o fluxo de pedidos.

Para parar e remover os contêineres mantendo os volumes, execute `docker compose down`. Para recriá-los, repita o comando de inicialização. A opção `down -v` apaga os dados dos volumes.

## Criar e consultar pedidos

```bash
curl -i http://127.0.0.1:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"product":"Mechanical Keyboard","quantity":2}'
```

Após a inserção e a confirmação de publicação sem devolução, a API retorna HTTP 201 e o caminho da consulta no cabeçalho `Location`. Exemplo de resposta com o estado inicial:

```json
{"order_id":"f29c6c11-3ce0-4ce5-8f20-0840f3d88999","status":"CRIADO"}
```

Substitua o UUID pelo recebido na criação.

```bash
curl -i http://127.0.0.1:8080/orders/f29c6c11-3ce0-4ce5-8f20-0840f3d88999
curl -i http://127.0.0.1:8080/health
curl -i http://127.0.0.1:8080/ready
```

| Rota | Comportamento |
| --- | --- |
| POST /orders | Aceita um objeto JSON UTF-8 de até 16 KiB, somente com product e quantity, sem chaves repetidas ou conteúdo adicional. |
| GET /orders/{order_id} | Retorna order_id, product, quantity, status e created_at em UTC. Exige UUID v4 canônico. |
| GET /health | Retorna 200 se o processo atende requisições. |
| GET /ready | Retorna 200 se o MongoDB responde ao Ping em até um segundo e a conexão AMQP consta como aberta. Não verifica a existência da fila nem o Worker. |

Os erros da API usam o formato `{"error":"service unavailable"}`. Os códigos são 400 para entrada inválida, 404 para recurso ausente, 405 para método incorreto, 413 para corpo excessivo, 415 para mídia incompatível, 500 para falha interna e 503 para indisponibilidade ou publicação incerta.

### Recuperar uma publicação pendente

A inserção cria o campo interno `publication_pending: true`. A API tenta alterá-lo para false após a confirmação do broker. Se apenas essa última atualização falhar, a resposta ainda é 201 e o log registra a pendência. O campo não aparece nas respostas HTTP.

Em caso de 503 ou desconexão, não repita automaticamente o POST. Ele gera um novo pedido. Verifique os logs da API e consulte as pendências no banco padrão do Compose.

```bash
docker compose logs --tail=100 api_service
docker compose exec mongodb mongosh --quiet --eval '
  const app = db.getSiblingDB(process.env.MONGO_INITDB_DATABASE);
  app.auth("trilia", process.env.MONGO_APP_PASSWORD);
  printjson(app.orders.find({publication_pending:true, status:"CRIADO"},
    {_id:0,order_id:1,created_at:1}).sort({created_at:1}).limit(50).toArray())'
```

Se personalizou a coleção, substitua `app.orders` pela coleção configurada. Documentos antigos sem o campo exigem análise separada. O marcador pode continuar ativo após uma publicação bem-sucedida. Confira o estado do pedido, a fila, a DLQ e os logs antes de agir. Quando necessário, um operador deve republicar o evento descrito em Mensageria com o mesmo UUID e limpar a pendência somente após confirmar o roteamento e a publicação. Não há reenvio automático nem endpoint administrativo. Uma reentrega pode repetir trabalho, e a atualização condicional protege o estado final.

### Credenciais de desenvolvimento

Os valores padrão do Compose são públicos e exclusivos para desenvolvimento local. O MongoDB cria o administrador `localadmin` e o usuário `trilia` com leitura e escrita no banco da aplicação. O RabbitMQ cria o usuário inicial `trilia`. A senha administrativa do MongoDB não é enviada aos executáveis.

Para substituir as senhas antes da primeira execução, defina `MONGO_ROOT_PASSWORD`, `MONGO_APP_PASSWORD` e `RABBITMQ_PASSWORD` no ambiente ou em `.env`. Para as duas senhas inseridas nas URLs, use letras, números e os caracteres `-._~` para evitar a necessidade de codificação. O Compose monta as URLs internas e ignora as URLs de execução direta do exemplo. Não compartilhe a saída de `docker compose config` com valores sensíveis.

A criação de usuários ocorre em volumes novos. Alterar as variáveis depois não atualiza credenciais persistidas. Para preservar os dados, altere os usuários no serviço correspondente antes de mudar o ambiente.

## Execução direta dos binários

Use Go 1.27.5 ou superior e acesso ao RabbitMQ 4.3 e a um MongoDB com permissão para criar índices. O MongoDB do Compose não publica porta no host. Para executar fora do Compose, ajuste MONGODB_URI e RABBITMQ_URL em uma cópia local de .env.example e carregue essa cópia. A partir da raiz do projeto, compile os dois executáveis com Bash.

```bash
go build -o bin/ ./cmd/...
```

Em um terminal, carregue o arquivo local ajustado e inicie a API.

```bash
set -a
source .env
set +a
./bin/api
```

Em outro terminal, inicie o Worker.

```bash
set -a
source .env
set +a
./bin/worker
```

Use Ctrl+C para encerrar cada processo. Para verificar a API, execute `curl -i http://127.0.0.1:8080/ready` em outro terminal. O resultado esperado é HTTP 200.

## Configuração

Os dois processos leem o mesmo conjunto de variáveis de ambiente na inicialização. O Go não carrega arquivos .env automaticamente. Para personalizar os valores, copie `.env.example` para `.env`, edite a cópia e use `source .env` nos comandos acima. Carregue apenas arquivos de confiança, pois o Bash executa seu conteúdo. Mantenha credenciais fora do arquivo de exemplo.

| Variável | Padrão | Regra |
| --- | --- | --- |
| HTTP_HOST | 127.0.0.1 | O Compose define 0.0.0.0 dentro do contêiner |
| HTTP_PORT | 8080 | Inteiro de 1 a 65535 |
| HTTP_READ_TIMEOUT | 5s | Prazo de leitura, inclusive de cabeçalhos, e limite de ociosidade |
| HTTP_WRITE_TIMEOUT | 10s | Prazo de escrita |
| MONGODB_URI | Obrigatória | mongodb ou mongodb+srv, com um único host |
| MONGODB_DATABASE | trilia | Até 63 caracteres, sem ponto |
| MONGODB_COLLECTION | orders | Até 170 caracteres, sem prefixo system. |
| RABBITMQ_URL | Obrigatória | amqp ou amqps, com um único host |
| RABBITMQ_QUEUE | orders.processing | Até 255 caracteres, sem prefixo amq. e diferente de orders.dead-letter |
| WORKER_PROCESSING_DELAY | 2s | Espera cancelável por pedido |
| SHUTDOWN_TIMEOUT | 10s | Prazo de encerramento HTTP ou de conclusão da entrega atual |
| LOG_LEVEL | INFO | DEBUG, INFO, WARN ou ERROR, sem distinção de maiúsculas |

Os padrões se aplicam somente a variáveis ausentes. Valores vazios ou inválidos interrompem a inicialização com código 1. Use durações positivas com unidade, como `500ms` ou `5s`. Os nomes de banco, coleção e fila aceitam letras ASCII, dígitos, hífen, sublinhado e, quando permitido, ponto. A validação das URLs é sintática e parcial. O Ping e a criação do índice verificam o acesso ao MongoDB na inicialização.

## Organização e verificação

Os pontos de entrada ficam em `cmd/api` e `cmd/worker`. O pacote `internal/config` concentra a configuração. Os testes unitários ficam próximos ao código de cada pacote. O domínio em `internal/orders` usa google/uuid e a persistência em `internal/mongodb` usa o driver oficial v2.

### Testes unitários e qualidade

Na raiz do projeto, com Go 1.27.5 ou superior, execute os comandos abaixo. O detector de corridas exige uma plataforma compatível, CGO e compilador C. A suíte padrão dispensa Docker quando as variáveis de integração não estão habilitadas.

```bash
gofmt -w cmd internal tests
go vet ./...
go build ./...
go test ./...
go test -race ./...
go test -coverprofile=coverage.out ./...
go tool cover -func=coverage.out
```

Os testes usam testing, httptest e o relógio virtual de testing/synctest. A criação é exercitada pelos handlers, incluindo a espera pela confirmação do broker. O perfil padrão inclui os pontos de entrada cmd, mas não instrumenta processos do Docker.

### Verificação rápida da API em execução

Com Bash, Go e os quatro serviços ativos, execute:

```bash
./scripts/smoke-test.sh
```

O script usa `http://127.0.0.1:8080` por padrão. Para outra porta, use `API_URL=http://127.0.0.1:9090 ./scripts/smoke-test.sh`. Não requer curl ou jq. **Cria um pedido de teste e o mantém no ambiente indicado.** Use somente em ambientes de teste ou desenvolvimento.

O teste espera até 15 segundos por /health e /ready, exige HTTP 201, valida o UUID e CRIADO e consulta o pedido a cada 150 ms por até 20 segundos. Verifica os dados persistidos e o estado PROCESSADO. Cada chamada HTTP tem prazo máximo de 10 segundos. O comando falha com código diferente de zero se o prazo expirar ou o contrato de criação estiver incorreto. Uma fila já congestionada pode ultrapassar o prazo.

### Fluxo completo com falhas em ambiente isolado

Para testar sem criar pedidos no ambiente atual, use Go e Docker local com Compose que suporte `!override` e `--wait` (validado em Linux com Compose v5.8.1). Execute:

```bash
go vet -tags=e2e ./tests/e2e
go test -tags=e2e -run '^TestCompose$' -count=1 -timeout=8m -v ./tests/e2e
```

O teste cria um projeto Compose com UUID, credenciais aleatórias, rede e volumes próprios. O arquivo `tests/e2e/compose.yaml` publica API, MongoDB e RabbitMQ em portas temporárias de 127.0.0.1 apenas nesse projeto. O ambiente de desenvolvimento mantém as portas originais. A execução precisa de espaço e memória para outra instância dos quatro serviços.

A suíte verifica o fluxo HTTP, entrada inválida, quatro criações concorrentes enquanto o Worker está parado, persistência da fila após reinício do broker, interrupção com prazo de 300 ms, reentrega e indisponibilidade do MongoDB. Após restaurar o broker, recria explicitamente API e Worker. Para exercitar a recuperação manual, remove a fila isolada, exige 503, consulta a pendência, republica com o mesmo UUID, limpa o marcador após confirmação e envia uma duplicata. Verifica o documento final, a contagem de pedidos e o esvaziamento das filas.

A limpeza automática remove somente os contêineres, a rede e os volumes do projeto de teste. Se houver encerramento forçado do processo de teste, confira o nome `trilia-test-<uuid>` registrado na saída antes de remover recursos remanescentes. Nunca execute `down -v` no projeto de desenvolvimento para limpar testes.

### Cobertura com integrações

Os testes de MongoDB e RabbitMQ abaixo são optativos. Se os serviços de teste já estiverem acessíveis ao processo Go, exporte `MONGODB_URI`, `MONGODB_DATABASE` e `RABBITMQ_URL` para esse ambiente e execute em Bash:

```bash
MONGO_INTEGRATION=1 RABBITMQ_INTEGRATION=1 go test -count=1 -timeout=60s -coverprofile=coverage-integration.out ./...
go tool cover -func=coverage-integration.out
```

Use conexões de teste com permissão para criar e remover as coleções e filas temporárias. As portas de dados do Compose padrão são internas. Para testar na rede do Compose sem publicá-las no host, use os comandos individuais a seguir. Os testes E2E têm tag própria e ficam fora desses dois perfis.

## Domínio e persistência

A entrada de criação contém apenas `product` e `quantity`. O nome deve ter de 1 a 200 pontos de código Unicode após a remoção dos espaços externos. A quantidade deve ser um inteiro positivo de 64 bits. O servidor gera o UUID v4, o status CRIADO e a data UTC. O MongoDB armazena `created_at` como BSON Date, um inteiro de 64 bits com os milissegundos desde 1970-01-01T00:00:00Z. O domínio trunca o instante para essa precisão antes de gravar.

O Worker registra CRIADO → PROCESSANDO → PROCESSADO com atualizações condicionais por identificador e estado anterior. A resposta 201 descreve o estado inicial. O primeiro GET já pode mostrar PROCESSANDO. Repita o GET após dois segundos para observar PROCESSADO. O tempo na fila depende da quantidade de pedidos anteriores.

Uma entrega já concluída recebe ACK sem executar a simulação novamente. Se o pedido estiver em PROCESSANDO, o Worker repete a espera. Consumidores concorrentes podem simular o mesmo pedido, mas apenas uma atualização muda o estado final.

O campo interno processing_due_at guarda o instante previsto para o fim da simulação. A cada dez segundos, uma rotina conclui pedidos ainda em PROCESSANDO cujo prazo venceu há pelo menos dez segundos. Essa recuperação cobre interrupções mesmo sem mensagem disponível e não remove a evidência da DLQ. Ela depende de um Worker e do banco disponíveis. O tempo decorrido só comprova a conclusão porque o exercício simula uma espera. Operações externas exigiriam outra estratégia.

Ao receber SIGINT ou SIGTERM, o Worker deixa de iniciar entregas e permite que a atual termine dentro de SHUTDOWN_TIMEOUT. Ao esgotar o prazo, cancela a espera e fecha o canal sem confirmar trabalho incompleto. Reserve tempo adicional para fechar os recursos ao ajustar o stop_grace_period do Compose.

## Teste de integração com MongoDB

Por padrão, `go test ./...` pula o teste que exige MongoDB. Com o ambiente Compose em execução e Go instalado em Linux, execute na raiz do projeto.

```bash
CGO_ENABLED=0 go test -c -o bin/mongodb.test ./internal/mongodb
docker compose run --rm --no-deps -e MONGO_INTEGRATION=1 -v "$PWD/bin/mongodb.test:/mongodb.test:ro" --entrypoint /mongodb.test api_service -test.v
```

O teste usa uma coleção temporária com UUID no banco configurado e a remove ao terminar. Verifica o índice, os tipos BSON, a consulta, os erros de domínio, as conclusões concorrentes e a proteção contra estados inesperados.

## Mensageria

O pacote `internal/rabbitmq` usa amqp091-go e a exchange padrão. O contrato JSON de publicação contém apenas os campos abaixo. O consumidor valida o UUID v4 canônico, o status, o UTF-8 e o limite de 1 KiB. Rejeita chaves de contrato repetidas ou com capitalização diferente e tolera metadados adicionais.

```json
{"order_id":"f29c6c11-3ce0-4ce5-8f20-0840f3d88999","status":"PROCESSANDO"}
```

- A publicação persistente em `orders.processing` exige confirmação positiva sem devolução. O prazo de cinco segundos inclui a espera por uma das oito vagas de publicação. Timeout significa resultado incerto.
- O consumidor usa prefetch 1 e só confirma após o retorno bem-sucedido da função de persistência. Cancelamentos deixam a mensagem sem confirmação.
- Entradas inválidas, pedidos ausentes e transições inválidas seguem para `orders.dead-letter`. Outras falhas de persistência permitem até duas reentregas após a tentativa inicial, com atrasos de 1 e 2 segundos. O broker encaminha falhas esgotadas à mesma DLQ.
- A conexão perdida interrompe o processo. O Compose tenta reiniciá-lo até três vezes em caso de falha. Se necessário, restabeleça o broker e execute `docker compose up -d`.
- As filas de quorum são duráveis. O ambiente local possui um único nó. A confirmação do broker não comprova processamento, e uma entrega pode se repetir. A inserção MongoDB e a publicação continuam independentes.

Confira as filas com `docker compose exec message_broker rabbitmqctl list_queues name messages consumers`. Se já existir um arquivo .env com RABBITMQ_QUEUE=orders, remova essa definição ou atualize para orders.processing. Não há migração automática. Antes de reenviar uma mensagem da DLQ, investigue a causa e confira o estado do pedido. Preserve o identificador original.

### Teste de integração com RabbitMQ

Com o Compose em execução e Go instalado em Linux, execute na raiz do projeto. O teste cria filas temporárias com nomes aleatórios e usa uma função de teste para representar o resultado da persistência.

```bash
CGO_ENABLED=0 go test -c -o bin/rabbitmq.test ./internal/rabbitmq
docker compose run --rm --no-deps -e RABBITMQ_INTEGRATION=1 -v "$PWD/bin/rabbitmq.test:/rabbitmq.test:ro" --entrypoint /rabbitmq.test api_service -test.v -test.timeout=40s
```

## Revisão de segurança e integração contínua

O workflow em `.github/workflows/ci.yml` verifica formatação, módulos, vet, testes, corridas, build e vulnerabilidades Go em pushes e pull requests. Em pull requests também executa TestCompose em um projeto descartável. Para reproduzir a análise Go localmente, execute `go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...` com acesso à base pública.

Use o Compose apenas em uma máquina de desenvolvimento confiável. A conta do RabbitMQ é compartilhada pelos dois processos e mantém permissões amplas no vhost. O broker limita mensagens a 64 KiB. O Worker valida eventos de até 1 KiB. O MongoDB exige leituras do primário e escritas confirmadas.

Novos volumes do broker criam o usuário sem tags administrativas. Em volumes antigos, confira as tags com `docker compose exec message_broker rabbitmqctl list_users`. Se a conta trilia servir exclusivamente a este projeto e puder ficar sem tags, remova-as com `docker compose exec message_broker rabbitmqctl set_user_tags trilia`. Confira novamente a lista. Preserve os volumes.

Em caso de bloqueio AMQP prolongado, a API interrompe a conexão compartilhada após dez segundos de operação. Verifique o reinício dos executáveis, as publicações pendentes e a DLQ. Após esgotar as três tentativas de reinício, restaure as dependências e execute `docker compose up -d`. Repetir um POST pode criar outro pedido.

Na revisão de 31/12/2026, o Trivy encontrou alertas altos nas imagens de infraestrutura e do compilador e um crítico na biblioteca TLS embutida no gosu da imagem MongoDB. Antes de exposição externa, reavalie as imagens e versões corrigidas, use credenciais individuais com privilégios mínimos, TLS, autenticação, autorização, limites de tráfego e monitoramento das filas e pendências. O govulncheck do CI cobre código Go e não substitui uma análise das imagens.
