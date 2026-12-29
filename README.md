# Trilia — processamento assíncrono de pedidos

O projeto terá uma API em Go para criar pedidos e um Worker para processá-los via RabbitMQ, com persistência no MongoDB.

Nesta etapa, os dois executáveis validam a configuração, emitem logs JSON e tratam SIGINT e SIGTERM. A API escuta em `127.0.0.1` e responde 404 a todas as rotas. O Worker aguarda um sinal de encerramento. Não há conexões externas, regras de negócio ou ambiente Docker Compose implementados.

## Execução local

Use Go 1.22 ou superior. A partir da raiz do projeto, compile os dois executáveis com Bash.

```bash
go build -o bin/ ./cmd/...
```

Em um terminal, carregue o exemplo local sem credenciais e inicie a API.

```bash
set -a
source .env.example
set +a
./bin/api
```

Em outro terminal, inicie o Worker.

```bash
set -a
source .env.example
set +a
./bin/worker
```

Use Ctrl+C para encerrar cada processo. Para verificar a API, execute `curl -i http://127.0.0.1:8080/orders` em outro terminal. O resultado esperado nesta etapa é HTTP 404.

## Configuração

Os dois processos leem o mesmo conjunto de variáveis de ambiente na inicialização. O Go não carrega arquivos .env automaticamente. Para personalizar os valores, copie `.env.example` para `.env`, edite a cópia e use `source .env` nos comandos acima. Carregue apenas arquivos de confiança, pois o Bash executa seu conteúdo. Mantenha credenciais fora do arquivo de exemplo.

| Variável | Padrão | Regra |
| --- | --- | --- |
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

Os padrões se aplicam somente a variáveis ausentes. Valores vazios ou inválidos interrompem a inicialização com código 1. Use durações positivas com unidade, como `500ms` ou `5s`. Os nomes de banco, coleção e fila aceitam letras ASCII, dígitos, hífen, sublinhado e, quando permitido, ponto. A validação das URLs é sintática e parcial. A autenticação e a disponibilidade dos serviços serão verificadas na etapa de integração.

## Organização e verificação

Os pontos de entrada ficam em `cmd/api` e `cmd/worker`. O pacote `internal/config` concentra a configuração e os testes unitários. O módulo usa apenas a biblioteca padrão do Go.

```bash
gofmt -w cmd internal
go mod tidy
go build ./...
go test ./...
go vet ./...
```
