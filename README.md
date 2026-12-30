# Trilia — processamento assíncrono de pedidos

O projeto terá uma API em Go para criar pedidos e um Worker para processá-los via RabbitMQ, com persistência no MongoDB.

A API e o Worker já se conectam ao MongoDB, executam Ping e garantem o índice único de pedidos antes de iniciar. Ambos encerram a conexão ao parar. A API ainda responde 404 e o Worker aguarda um sinal. A rota de criação e a integração com RabbitMQ ainda estão pendentes.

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
curl -i http://127.0.0.1:8080/orders
```

| Serviço | Resultado esperado |
| --- | --- |
| mongodb | healthy após autenticação do usuário da aplicação e ping |
| message_broker | healthy com nó ativo e portas internas acessíveis |
| api_service | Em execução, com HTTP 404 em localhost na porta 8080 |
| worker_service | Em execução, aguardando sinal |

Apenas a API publica uma porta no host, limitada a 127.0.0.1. Na rede do projeto, os endereços são `mongodb:27017` e `message_broker:5672`. Não há painel administrativo publicado. Para inspecionar o broker, use `docker compose exec message_broker rabbitmqctl list_users`. Os estados dos contêineres não comprovam o fluxo de pedidos.

Para parar e remover os contêineres mantendo os volumes, execute `docker compose down`. Para recriá-los, repita o comando de inicialização. A opção `down -v` apaga os dados dos volumes.

### Credenciais de desenvolvimento

Os valores padrão do Compose são públicos e exclusivos para desenvolvimento local. O MongoDB cria o administrador `localadmin` e o usuário `trilia` com leitura e escrita no banco da aplicação. O RabbitMQ cria o usuário inicial `trilia`. A senha administrativa do MongoDB não é enviada aos executáveis.

Para substituir as senhas antes da primeira execução, defina `MONGO_ROOT_PASSWORD`, `MONGO_APP_PASSWORD` e `RABBITMQ_PASSWORD` no ambiente ou em `.env`. Para as duas senhas inseridas nas URLs, use letras, números e os caracteres `-._~` para evitar a necessidade de codificação. O Compose monta as URLs internas e ignora as URLs de execução direta do exemplo. Não compartilhe a saída de `docker compose config` com valores sensíveis.

A criação de usuários ocorre em volumes novos. Alterar as variáveis depois não atualiza credenciais persistidas. Para preservar os dados, altere os usuários no serviço correspondente antes de mudar o ambiente.

## Execução direta dos binários

Use Go 1.25 ou superior e um MongoDB acessível com permissão para criar índices. O MongoDB do Compose não publica porta no host. Para executar fora do Compose, ajuste MONGODB_URI em uma cópia local de .env.example e carregue essa cópia. A partir da raiz do projeto, compile os dois executáveis com Bash.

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

Use Ctrl+C para encerrar cada processo. Para verificar a API, execute `curl -i http://127.0.0.1:8080/orders` em outro terminal. O resultado esperado nesta etapa é HTTP 404.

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
| RABBITMQ_QUEUE | orders | Até 255 caracteres, sem prefixo amq. |
| WORKER_PROCESSING_DELAY | 2s | Duração reservada para a futura simulação |
| SHUTDOWN_TIMEOUT | 10s | Prazo para encerrar o servidor HTTP |
| LOG_LEVEL | INFO | DEBUG, INFO, WARN ou ERROR, sem distinção de maiúsculas |

Os padrões se aplicam somente a variáveis ausentes. Valores vazios ou inválidos interrompem a inicialização com código 1. Use durações positivas com unidade, como `500ms` ou `5s`. Os nomes de banco, coleção e fila aceitam letras ASCII, dígitos, hífen, sublinhado e, quando permitido, ponto. A validação das URLs é sintática e parcial. O Ping e a criação do índice verificam o acesso ao MongoDB na inicialização.

## Organização e verificação

Os pontos de entrada ficam em `cmd/api` e `cmd/worker`. O pacote `internal/config` concentra a configuração e os testes unitários. O domínio em `internal/orders` usa google/uuid e a persistência em `internal/mongodb` usa o driver oficial v2.

```bash
gofmt -w cmd internal
go mod tidy
go build ./...
go test ./...
go vet ./...
```

## Domínio e persistência

A entrada de criação contém apenas `product` e `quantity`. O nome deve ter de 1 a 200 pontos de código Unicode após a remoção dos espaços externos. A quantidade deve ser um inteiro positivo de 64 bits. O servidor gera o UUID v4, o status CRIADO e a data UTC. O MongoDB armazena `created_at` como BSON Date, um inteiro de 64 bits com os milissegundos desde 1970-01-01T00:00:00Z. O domínio trunca o instante para essa precisão antes de gravar.

A conclusão usa uma atualização atômica de CRIADO para PROCESSADO. PROCESSANDO pertence à futura mensagem. Repetir a conclusão de um pedido já processado resulta em sucesso sem alterar o documento.

## Teste de integração com MongoDB

Por padrão, `go test ./...` pula o teste que exige MongoDB. Com o ambiente Compose em execução e Go instalado em Linux, execute na raiz do projeto.

```bash
CGO_ENABLED=0 go test -c -o bin/mongodb.test ./internal/mongodb
docker compose run --rm --no-deps -e MONGO_INTEGRATION=1 -v "$PWD/bin/mongodb.test:/mongodb.test:ro" --entrypoint /mongodb.test api_service -test.v
```

O teste usa uma coleção temporária com UUID no banco configurado e a remove ao terminar. Verifica o índice, os tipos BSON, a consulta, os erros de domínio, as conclusões concorrentes e a proteção contra estados inesperados.
