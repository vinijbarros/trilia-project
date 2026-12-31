# Processamento assíncrono de pedidos

A API em Go grava o pedido no MongoDB e publica uma tarefa no RabbitMQ. Um Worker independente, também em Go, simula dois segundos de processamento e atualiza o mesmo documento. **O HTTP 201 indica que a gravação foi confirmada e que o RabbitMQ aceitou e encaminhou a mensagem à fila.** Consulte a URL do pedido para acompanhar o processamento.

<a id="quick-start"></a>

## Início rápido

Instale o Docker Engine com o plugin Compose e o BuildKit ou use o Docker Desktop. Com a porta 8080 livre, execute os comandos abaixo na raiz do repositório. Não é preciso instalar o Go localmente nem criar um arquivo de variáveis de ambiente.

```sh
docker compose up --build -d
docker compose ps
```

Aguarde até que o MongoDB e o RabbitMQ apareçam como `healthy`. Os exemplos usam Bash, curl e sed. Mantenha a mesma sessão do terminal para reutilizar as variáveis. Se a API ainda estiver iniciando, repita a consulta a `/ready` antes de criar o pedido.

```bash
base=http://127.0.0.1:8080
curl -fsS "$base/health"
curl -fsS "$base/ready"
```

Quando `/ready` retornar HTTP 200, crie um pedido e consulte seu estado atual.

```bash
response=$(curl -fsS -D /dev/stderr "$base/orders" \
  -H 'Content-Type: application/json' \
  -d '{"product":"Mechanical Keyboard","quantity":2}')
echo "$response"
id=$(printf '%s' "$response" | sed -n 's/.*"order_id":"\([^"]*\)".*/\1/p')
curl -fsS "$base/orders/$id"
```

O POST retorna `201 Created` e o cabeçalho `Location` com o caminho do pedido. Veja um exemplo de resposta.

```json
{"order_id":"cef2f16f-1686-4ad0-b7e4-bdcc2bd38c1c","status":"CRIADO"}
```

Repita a consulta após alguns segundos. Cada novo POST gera um identificador diferente.

```bash
curl -fsS "$base/orders/$id"
```

```json
{
  "order_id": "cef2f16f-1686-4ad0-b7e4-bdcc2bd38c1c",
  "product": "Mechanical Keyboard",
  "quantity": 2,
  "status": "PROCESSADO",
  "created_at": "2026-12-31T14:32:54.372Z"
}
```

Para demonstrar o processamento assíncrono em um ambiente local exclusivo, execute `docker compose stop worker_service`, crie outro pedido e consulte seu estado. Ele deve permanecer em CRIADO. Execute `docker compose start worker_service` e consulte periodicamente a mesma URL até o pedido atingir PROCESSADO.

Para encerrar os serviços e preservar os volumes nomeados, execute `docker compose down`.

## Arquitetura

```mermaid
flowchart LR
    C[Cliente] -->|POST ou GET| A[api_service]
    A -->|Inserção e consulta| M[(mongodb)]
    A -->|Evento persistente| B[message_broker]
    B -->|Confirmação ou devolução| A
    B -->|orders.processing| W[worker_service]
    W -->|Atualizações condicionais| M
    W -->|ACK ou rejeição| B
    B -->|Encaminhamento de falhas| D[orders.dead-letter]
```

A API usa Go 1.27.5, net/http, log/slog, google/uuid, o driver oficial do MongoDB para Go e amqp091-go. O Compose executa MongoDB 8.0 e RabbitMQ 4.3. Cada binário roda com o UID 65532 em sua própria imagem baseada em `scratch`.

| Localização | Responsabilidade |
| --- | --- |
| cmd/api, cmd/worker | Inicializar dependências, tratar sinais e coordenar o encerramento |
| internal/config, internal/orders | Validar configurações, dados do domínio e eventos |
| internal/api, internal/worker | Atender requisições HTTP e processar pedidos |
| internal/mongodb, internal/rabbitmq | Armazenar documentos, declarar filas e gerenciar entregas |
| Dockerfile.api, Dockerfile.worker, docker/, docker-compose.yml | Compilar as aplicações, inicializar o banco e configurar os serviços locais |
| scripts/, tests/e2e/ | Executar o teste básico e os cenários isolados de falha |
| .github/workflows/ci.yml | Automatizar as verificações de qualidade |

## API HTTP

| Método e caminho | Sucesso | Comportamento |
| --- | --- | --- |
| POST /orders | 201 | Cria o pedido e publica o evento |
| GET /orders/{order_id} | 200 | Consulta o estado atual pelo UUID v4 em formato canônico com letras minúsculas |
| GET /health | 200 | O processo responde com `{"status":"ok"}` |
| GET /ready | 200 | O MongoDB responde ao ping e a conexão AMQP local está aberta |

Envie um único objeto JSON em UTF-8, com `Content-Type: application/json` e tamanho máximo de 16 KiB. As duas chaves são obrigatórias e diferenciam maiúsculas de minúsculas. A API rejeita chaves duplicadas, campos extras e conteúdo JSON adicional após o objeto.

- `product` deve conter de 1 a 200 pontos de código Unicode após a remoção dos espaços nas extremidades.
- `quantity` deve ser um inteiro positivo representável em 64 bits com sinal.

O servidor define o identificador, o status inicial e a data de criação. O MongoDB armazena o instante em UTC como BSON Date, com precisão de milissegundos. A API retorna datas no formato RFC 3339 e omite os campos internos de reconciliação.

### Erros

```bash
curl -i -sS "$base/orders" -H 'Content-Type: application/json' -d '{"product":"","quantity":0}'
```

A API retorna HTTP 400 com `{"error":"product must contain 1 to 200 Unicode code points"}`.

| HTTP | Significado |
| --- | --- |
| 400 | JSON, campos ou identificador inválidos |
| 404 | Pedido ou rota inexistente |
| 405 | Método não permitido. Consulte o cabeçalho Allow |
| 413 | Corpo da requisição acima de 16 KiB |
| 415 | Tipo de conteúdo ausente ou incompatível |
| 500 | Falha interna na criação ou conflito inesperado |
| 503 | Dependência indisponível, falha na publicação ou na verificação de prontidão |

## Ciclo de vida do pedido e contrato da mensagem

`CRIADO → PROCESSANDO → PROCESSADO`

A resposta do POST informa o estado inicial. Um GET logo em seguida já pode mostrar um estado posterior. A API publica o evento JSON persistente abaixo na exchange padrão do RabbitMQ e usa o nome da fila como chave de roteamento.

```json
{"order_id":"cef2f16f-1686-4ad0-b7e4-bdcc2bd38c1c","status":"PROCESSANDO"}
```

O consumidor aceita mensagens de até 1 KiB, valida o UUID e o status do evento e rejeita campos ambíguos do contrato. O broker aplica um limite separado de 64 KiB por mensagem. Os eventos omitem o produto e a quantidade.

### Confiabilidade e idempotência

- O índice único de `order_id` impede identificadores duplicados. A inserção define `publication_pending=true`. A API aguarda até cinco segundos pela confirmação positiva do broker e verifica se houve devolução com a opção `mandatory`. Após a confirmação, tenta desativar o marcador. Se essa atualização falhar, a API registra o erro e ainda pode responder com 201.
- O MongoDB e o RabbitMQ confirmam suas operações de forma independente. Mesmo após um 503 ou a perda da resposta, o pedido pode estar gravado ou até concluído. **Repetir o POST gera outro identificador.** Confira os logs e os documentos pendentes antes de tentar novamente.
- Cada Worker consome uma entrega por vez, com ACK manual e `prefetch` igual a 1. As escritas condicionais impedem a regressão do estado. O Worker confirma duplicatas de pedidos concluídos. Se o pedido estiver em PROCESSANDO, repete a espera. Vários Workers podem repetir a simulação, mas apenas um efetiva a transição final.
- A cada dez segundos, o Worker usa o relógio do banco para identificar e concluir simulações cujo prazo venceu há pelo menos dez segundos. Essa recuperação só é válida para uma espera sem efeitos externos.
- Eventos inválidos, pedidos inexistentes e estados inválidos levam a mensagem à fila durável `orders.dead-letter`. Em falhas transitórias, o broker permite duas reentregas, após um e dois segundos, antes de encaminhar a mensagem à fila de falhas. Se o processamento for interrompido, a entrega fica sem confirmação.
- Os sinais SIGINT e SIGTERM interrompem a entrada de novas tarefas e permitem concluir a operação em andamento. O Compose aguarda 15 segundos antes de forçar o encerramento. Revise esse prazo ao aumentar os tempos de espera.

## Variáveis de ambiente

O Compose fornece valores padrão para desenvolvimento local. Para executar as aplicações diretamente, exporte as variáveis no terminal antes de iniciar `go run ./cmd/api` e `go run ./cmd/worker` em sessões separadas. Os binários não carregam arquivos `.env`. As URLs de localhost em `.env.example` exigem que os serviços estejam acessíveis diretamente pela máquina.

| Variável | Padrão ou origem | Finalidade |
| --- | --- | --- |
| HTTP_HOST | 127.0.0.1 localmente, 0.0.0.0 no Compose | Endereço de escuta da API |
| HTTP_PORT | 8080 | Porta da API publicada na interface local |
| HTTP_READ_TIMEOUT / HTTP_WRITE_TIMEOUT | 5s / 10s | Prazos de leitura da requisição e escrita da resposta |
| MONGODB_URI | Obrigatória fora do Compose | Conexão com leitura no primário e escrita confirmada |
| MONGODB_DATABASE / MONGODB_COLLECTION | trilia / orders | Banco e coleção de pedidos |
| RABBITMQ_URL | Obrigatória fora do Compose | Conexão AMQP |
| RABBITMQ_QUEUE | orders.processing | Fila durável do tipo quorum |
| WORKER_PROCESSING_DELAY | 2s | Duração do processamento simulado |
| SHUTDOWN_TIMEOUT | 10s | Prazo por operação durante o encerramento |
| LOG_LEVEL | INFO | DEBUG, INFO, WARN ou ERROR |
| MONGO_ROOT_PASSWORD / MONGO_APP_PASSWORD / RABBITMQ_PASSWORD | Padrões de desenvolvimento do Compose | Credenciais locais iniciais |

O Compose monta internamente as duas URLs de conexão. Use senhas com caracteres seguros para interpolação em URLs. Alterar as variáveis de inicialização não atualiza as credenciais dos volumes existentes. Informe durações positivas no formato do Go, como `500ms` ou `2s`.

<a id="testing"></a>

## Testes

Use Go 1.27.5 ou superior. O detector de condições de corrida exige CGO e um compilador C em uma plataforma compatível. A suíte padrão ignora os testes que usam dependências reais.

```sh
gofmt -l .
go mod tidy
go vet ./...
go build ./...
go test ./...
go test -race ./...
go test -coverprofile=coverage.out ./...
go tool cover -func=coverage.out
go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
```

Com o ambiente local em execução, `bash scripts/smoke-test.sh` cria um pedido e o mantém no banco. Defina `API_URL` para usar outro endereço.

Para testar falhas e recuperação de forma isolada, use Docker Compose 2.24.4 ou superior com suporte a `!override`. O comando abaixo cria um projeto separado com credenciais aleatórias e portas na interface local, interrompe os serviços desse projeto e remove apenas os volumes temporários que ele criou.

```sh
go test -tags=e2e -run '^TestCompose$' -count=1 -timeout=8m -v ./tests/e2e
```

Para executar os testes de integração individuais, exporte `MONGODB_URI`, `MONGODB_DATABASE` e `RABBITMQ_URL` apontando para instâncias de teste acessíveis. O Compose padrão mantém as portas do banco e do broker na rede interna. No ambiente de teste, conceda permissão para criar e excluir coleções, índices e filas. Os testes usam nomes aleatórios para esses recursos.

```sh
MONGO_INTEGRATION=1 RABBITMQ_INTEGRATION=1 go test -race -count=1 ./...
```

A integração contínua verifica a formatação e os módulos, executa `go vet`, os testes unitários e o detector de condições de corrida, compila as aplicações e roda o `govulncheck` em cada push e pull request. Os pull requests também executam `TestCompose`.

## Solução de problemas

| Sintoma | Verificação ou ação |
| --- | --- |
| Porta em uso | Escolha uma porta livre em HTTP_PORT e atualize a URL base dos exemplos |
| Falha na inicialização ou HTTP 503 | Execute `docker compose ps` e `docker compose logs --tail=50 api_service worker_service`. A verificação de prontidão não testa o roteamento nem a presença de consumidores |
| Pedido permanece em CRIADO | Verifique o Worker, o marcador de publicação pendente, os logs da API e o tamanho da fila |
| Pedido permanece em PROCESSANDO | Verifique a disponibilidade do Worker, a conexão com o MongoDB, o campo `processing_due_at` e a fila de falhas |
| Perda de conexão com o broker | Restabeleça as dependências e execute `docker compose up -d` se as três tentativas de reinício das aplicações se esgotarem |

Consulte as entregas com `docker compose exec message_broker rabbitmqctl list_queues name messages_ready messages_unacknowledged`. Após um bloqueio prolongado na publicação, a API fecha a conexão AMQP compartilhada. O resultado das publicações simultâneas pode ficar incerto.

Para a reconciliação manual, aguarde o processamento das mensagens acumuladas e examine os pedidos que continuam em CRIADO com `publication_pending=true`. O marcador sozinho não comprova a perda da mensagem. Se necessário, republique o evento documentado com o identificador original, persistência, roteamento obrigatório e confirmação de publicação. Desative o marcador somente após confirmar o encaminhamento à fila. Consulte o cenário de recuperação em `tests/e2e/compose_test.go`. A API não oferece uma rota pública de reenvio.

## Segurança e limitações conhecidas

Execute o projeto em uma máquina de desenvolvimento confiável. A API não possui autenticação, TLS nem limitação de requisições. O Compose expõe apenas HTTP em localhost. As senhas de desenvolvimento são públicas. Evite compartilhar a configuração do Compose com os valores das variáveis já preenchidos. Volumes existentes do RabbitMQ podem manter tags administrativas. Confira as permissões com `docker compose exec message_broker rabbitmqctl list_users` antes de alterá-las.

Cada dependência roda em um único nó. Os volumes nomeados preservam os dados durante a recriação dos contêineres, mas não protegem contra a perda da máquina. Mensagens podem ser entregues mais de uma vez. A revisão das publicações pendentes e da fila de falhas exige intervenção manual.

Uma auditoria anterior identificou pacotes vulneráveis nas imagens de infraestrutura e de compilação, inclusive uma vulnerabilidade crítica na biblioteca TLS incorporada ao binário `gosu` da imagem do MongoDB. Repita a análise antes da implantação.

## Decisões técnicas e melhorias futuras

O [guia técnico](docs/TECHNICAL_WALKTHROUGH.md) explica a escolha de um único módulo Go, o uso da biblioteca HTTP padrão, as atualizações condicionais do MongoDB e o modelo de entrega do RabbitMQ. Os registros detalhados ficam nos arquivos locais `docs/DECISIONS.md` e `docs/ARCHITECTURE.md`, fora do Git.

Para produção, priorize autenticação, TLS, credenciais com privilégios mínimos, imagens corrigidas, cópias de segurança, monitoramento das filas e testes de recuperação em caso de falha. Considere chaves de idempotência HTTP e um publicador que reconcilie automaticamente os documentos pendentes. Operações com efeitos externos exigiriam uma estratégia própria de deduplicação.
