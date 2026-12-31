# Decisões técnicas

A API confirma a criação do pedido depois de gravá-lo no MongoDB e verificar a publicação no RabbitMQ. O Worker conclui o processamento de forma assíncrona. Essa separação permite receber pedidos enquanto o consumidor está parado, desde que o banco e o broker estejam disponíveis.

## Guia de leitura

A primeira parte descreve o comportamento atual. O [histórico de decisões](#histórico-de-decisões) reúne os registros de arquitetura (ADRs) na ordem em que foram escritos. Cada registro explica o problema, a escolha, as alternativas, os benefícios, os custos e os cuidados de segurança. A situação indica quais partes foram substituídas.

| Decisão | Motivo | Benefício prático | Registros |
| --- | --- | --- | --- |
| Separar API e Worker em um módulo Go | Os processos têm ciclos de vida distintos e compartilham contratos. | É possível reiniciar o consumidor sem interromper a criação de pedidos. | [001](#adr-001), [005](#adr-005), [025](#adr-025) |
| Usar net/http e validar a entrada | Quatro rotas exigem um contrato pequeno e preciso. | A API rejeita dados ambíguos antes de gravar e pode ser testada com httptest. | [002](#adr-002), [017](#adr-017), [021](#adr-021) |
| Gerar UUID e atualizar o MongoDB por estado | Reentregas e consumidores concorrentes podem disputar o mesmo pedido. | O índice protege a unicidade e a atualização condicional preserva o estado final. | [011](#adr-011), [012](#adr-012), [018](#adr-018), [022](#adr-022) |
| Separar confirmação de publicação e ACK | A aceitação pelo broker e a conclusão do trabalho ocorrem em momentos diferentes. | O cliente recebe a resposta sem esperar a simulação e o Worker pode retomar entregas interrompidas. | [003](#adr-003), [013](#adr-013), [014](#adr-014), [019](#adr-019) |
| Gravar a pendência junto com o pedido | Uma falha pode ocorrer entre a escrita e a publicação. | O operador consegue identificar pedidos que precisam de reconciliação mesmo sem logs. | [006](#adr-006), [016](#adr-016) |
| Limitar reentregas e separar falhas | A repetição indefinida de um evento inválido consome capacidade. | O Worker continua atendendo a fila e preserva o evento para análise. | [015](#adr-015), [018](#adr-018), [023](#adr-023) |
| Limitar a espera no encerramento | Uma operação em andamento pode terminar durante o desligamento. | O Worker pode concluir a entrega ou deixá-la disponível para reenvio. | [007](#adr-007), [019](#adr-019), [025](#adr-025) |
| Isolar os serviços e reduzir privilégios | Só a API precisa receber tráfego do host. | O banco e o broker ficam na rede interna e os executáveis rodam sem root. | [008](#adr-008), [009](#adr-009), [010](#adr-010), [023](#adr-023), [026](#adr-026) |
| Separar testes por ambiente | Falhas distribuídas dependem de serviços reais e custam mais para reproduzir. | A suíte local é rápida e os testes isolados permitem interromper serviços sem afetar os dados de desenvolvimento. | [020](#adr-020), [021](#adr-021), [024](#adr-024), [027](#adr-027) |

## Dois executáveis em um módulo Go

A [API](../cmd/api/main.go) e o [Worker](../cmd/worker/main.go) têm ciclos de vida independentes. Cada processo inicializa suas conexões e recebe as dependências por injeção manual. Um módulo único permite compartilhar os contratos, a configuração e as versões das bibliotecas. Alterações nessas dependências precisam ser validadas nos dois executáveis.

## API com net/http

O `ServeMux` da biblioteca padrão atende às quatro rotas e permite extrair o identificador com `PathValue`. O número reduzido de rotas torna dispensável um framework. A [camada HTTP](../internal/api/handler.go) assume a validação do JSON, o limite de 16 KiB e a padronização dos erros.

## MongoDB e controle de estado

O [repositório](../internal/mongodb/repository.go) mantém os dados do pedido e os marcadores de recuperação no mesmo documento. O servidor gera um UUID v4 e o índice único em `order_id` impede a inserção de dois documentos com o mesmo identificador.

Cada atualização filtra pelo identificador e pelo estado anterior. Assim, o MongoDB aplica a transição de forma atômica por documento e impede que um pedido concluído volte a um estado anterior.

| Estado encontrado | Ação do Worker |
| --- | --- |
| CRIADO | Grava PROCESSANDO e o prazo `processing_due_at` na mesma operação e inicia a espera. |
| PROCESSANDO | Repete a espera para retomar uma simulação interrompida. |
| PROCESSADO | Confirma a entrega sem repetir a espera ou alterar o documento. |

Dois consumidores podem executar a simulação ao mesmo tempo. Apenas um consegue efetivar a transição final. Essa proteção vale para reentregas do mesmo pedido. Repetir o POST gera outro UUID.

## RabbitMQ e confirmações de entrega

A [configuração do RabbitMQ](../internal/rabbitmq/broker.go) usa a exchange padrão e o nome da fila durável `orders.processing` como chave de roteamento. O fluxo distribui tarefas entre consumidores e exige confirmação por entrega. Recursos como retenção de histórico e releitura por grupos independentes, disponíveis no Kafka, ficam fora do escopo.

| Mecanismo | Garantia e consequência |
| --- | --- |
| [Confirmação de publicação](../internal/rabbitmq/publish.go) | A API aguarda a confirmação do broker e verifica devoluções com `mandatory`, pois uma mensagem sem rota também pode receber confirmação positiva. Cada publicação tem um canal próprio, com até oito publicações simultâneas. |
| [ACK manual](../internal/rabbitmq/consume.go) | O Worker confirma a entrega após persistir ou verificar a conclusão. Se o ACK falhar depois da escrita, o broker poderá reenviar a mensagem. |

O cliente HTTP aguarda a confirmação da publicação. O ACK do Worker ocorre de forma independente.

## Consistência entre MongoDB e RabbitMQ

A gravação e a publicação são operações independentes. Para permitir recuperação sem acrescentar outro serviço, a API insere o pedido com `publication_pending=true`.

- Se a publicação falhar ou o resultado for incerto, a API mantém o pedido e tenta responder com HTTP 503.
- Se a publicação for confirmada, a API tenta limpar o marcador. Uma falha nessa atualização gera um registro no log e preserva o HTTP 201.
- Na reconciliação manual, o operador verifica os logs, a fila e o estado do documento antes de republicar com o UUID original. O marcador isolado não comprova perda da mensagem.

O [teste de ponta a ponta](../tests/e2e/compose_test.go) reproduz a falha de roteamento, a recuperação manual e a entrega duplicada.

## Falhas, reentregas e recuperação

Cada Worker usa `prefetch=1` e processa uma entrega por vez. A fila de quorum permite duas reentregas por falha transitória, com atrasos de um e dois segundos. Esgotado o limite, o broker encaminha a mensagem à fila de falhas `orders.dead-letter`. Eventos inválidos, pedidos ausentes e estados inesperados seguem diretamente para essa fila.

A cada dez segundos, o Worker conclui simulações cujo prazo venceu há pelo menos dez segundos. A recuperação depende de um Worker ativo, do MongoDB e de um prazo válido. Ela pode concluir o documento mesmo que a mensagem esteja na fila de falhas. Por isso, a análise operacional deve consultar o banco e a fila separadamente.

A recuperação por tempo só é válida porque o processamento simula uma espera. Uma operação externa, como uma cobrança, exigiria confirmação do provedor e controle próprio de duplicidade.

## Encerramento controlado

Ao receber SIGINT ou SIGTERM, a API inicia o encerramento do servidor HTTP. O Worker interrompe a entrada de novas tarefas e aguarda a entrega atual até `SHUTDOWN_TIMEOUT`. Se o prazo expirar, cancela a espera, aguarda até mais um segundo pela saída do consumidor e libera os recursos. O trabalho incompleto fica sem ACK e pode ser entregue novamente. O Compose permite 15 segundos antes do encerramento forçado.

## Infraestrutura e verificação

Os [Dockerfiles da API](../Dockerfile.api) e [do Worker](../Dockerfile.worker) separam a compilação da execução. Cada imagem final contém o binário e os certificados necessários. Isso reduz o tamanho da imagem e a quantidade de ferramentas disponíveis no contêiner. A investigação de falhas depende dos logs e de ferramentas externas ao contêiner.

O [Compose](../docker-compose.yml) aguarda as verificações de saúde do banco e do broker antes de iniciar as aplicações. Volumes nomeados preservam os dados ao recriar contêineres. As verificações de inicialização não garantem disponibilidade contínua.

Os [testes](../README.md#testing) combinam validações locais, integração com MongoDB e RabbitMQ e um ambiente descartável para simular interrupções. O [workflow de CI](../.github/workflows/ci.yml) executa as verificações de Go em pushes e pull requests e reserva o cenário completo com Compose para pull requests.

## Limitações e evolução

- **Operação local.** MongoDB e RabbitMQ usam um nó cada. Antes de uma implantação externa, as prioridades são autenticação HTTP, TLS, contas com permissões restritas, imagens corrigidas, restauração de backups testada e alertas para pendências e filas. A rota `/ready` não verifica consumidores nem detecta uma fila removida.
- **Reconciliação.** Um publicador automático poderia reservar pedidos pendentes por prazo limitado e atualizar o marcador após a confirmação. Reentregas ainda seriam possíveis. Uma chave de idempotência HTTP permitiria reconhecer tentativas repetidas do cliente.
- **Escala.** Com dois segundos de espera por tarefa, a capacidade teórica de cada Worker é de meio pedido por segundo, desconsiderando os custos de comunicação. Antes de aumentar o número de réplicas, convém medir a vazão, a latência e o custo da busca periódica por pedidos vencidos. Para replicar a API, é preciso distribuir as requisições entre as instâncias.

## Histórico de decisões

A [ADR-018](#adr-018) substitui a transição direta descrita nas ADRs 004 e 012. Hoje o Worker persiste PROCESSANDO antes de concluir o pedido. As comparações com outras tecnologias na síntese explicam a solução atual e não representam medições de desempenho.

<a id="adr-001"></a>

## ADR-001 — Executar dois programas Go em um único módulo

- **Contexto** O desafio separa o recebimento de requisições HTTP do processamento em segundo plano e exige que um único comando inicie o ambiente.
- **Decisão** Gerar executáveis separados para a API e o Worker a partir de um módulo Go. Usar um Dockerfile com múltiplos estágios de compilação e um estágio final para cada serviço. Executar ambos com MongoDB e RabbitMQ via Docker Compose. Usar net/http, log/slog, o driver oficial do MongoDB para Go, amqp091-go, testing e httptest. Injetar dependências manualmente.
- **Justificativa** Os programas têm ciclos de vida distintos e compartilham os tipos de dados dos pedidos e a configuração de infraestrutura. As bibliotecas solicitadas cobrem as operações necessárias.
- **Alternativas consideradas** Executar o consumidor no processo da API vincularia sua disponibilidade à do serviço HTTP. Módulos separados exigiriam gerenciar dependências em mais de um lugar. Um framework web traria pouco benefício para uma única rota. O enunciado admite outros brokers, mas o projeto exige RabbitMQ.
- **Vantagens** Reinicialização independente dos serviços, contratos compartilhados e uma única definição de compilação.
- **Desvantagens** Os programas compartilham as versões das dependências e exigem testes de integração entre processos.
- **Considerações de segurança** Executar os serviços com usuários sem privilégios de root, manter credenciais fora das imagens e expor apenas a API na interface local da máquina.
- **Situação** Aceita com alteração nos Dockerfiles pela [ADR-008](#adr-008).

<a id="adr-002"></a>

## ADR-002 — Validar pedidos na entrada da API HTTP

- **Contexto** O enunciado especifica os tipos dos campos e a unicidade do identificador. Deixa em aberto os limites de entrada, o formato do identificador e as respostas de erro.
- **Decisão** Aceitar um único objeto JSON com product do tipo string e quantity do tipo inteiro positivo de 64 bits com sinal. Remover os espaços das extremidades de product e rejeitar o valor se ficar vazio. Limitar o corpo a 16 KiB. Retornar 400 para entradas inválidas, 413 para corpos acima do limite e 415 para tipos de mídia incompatíveis. Gerar um UUID v4 com github.com/google/uuid e criar um índice único em order_id no MongoDB antes de atender requisições. Armazenar created_at como data BSON em UTC.
- **Justificativa** As requisições são pequenas. Limites explícitos restringem o uso de recursos e facilitam os testes de entradas inválidas. O índice garante a unicidade mesmo com várias instâncias da API.
- **Alternativas consideradas** O ObjectId do MongoDB é viável, mas o projeto dá preferência ao UUID. Identificadores gerados pelo cliente exigiriam uma política de conflitos. Corpos sem limite aumentariam o risco de consumo excessivo de memória.
- **Vantagens** Identificadores públicos estáveis e tratamento previsível das entradas.
- **Desvantagens** O limite de tamanho e a exigência de quantidade positiva são premissas do projeto. Requisições repetidas criam pedidos independentes.
- **Considerações de segurança** Decodificar os dados em campos tipados, usar operações de banco predefinidas e retornar erros genéricos sem expor detalhes do driver.
- **Situação** Aceita.

<a id="adr-003"></a>

## ADR-003 — Publicar após a inserção e exigir confirmação do RabbitMQ

- **Contexto** Nesta arquitetura, a inserção no MongoDB e a publicação no RabbitMQ não formam uma operação atômica. A API deve publicar antes de retornar 201. O enunciado não exige recuperação automática.
- **Decisão** Inserir o pedido como CRIADO. Publicar uma mensagem persistente em uma fila durável com a opção mandatory e confirmações de publicação ativadas. Antes de retornar 201, verificar se houve devolução da mensagem e exigir confirmação positiva sem devolução correspondente. Limitar o tempo de espera. Se uma dependência falhar ou o resultado for incerto, retornar 503 quando possível, registrar o identificador do pedido e a etapa da falha e preservar o pedido caso tenha sido inserido. Recuperar manualmente os pedidos pendentes conforme descrito em [Consistência entre MongoDB e RabbitMQ](#consistência-entre-mongodb-e-rabbitmq).
- **Justificativa** Essa sequência atende ao fluxo solicitado com pouca infraestrutura adicional. O RabbitMQ pode confirmar uma publicação mesmo sem conseguir encaminhar a mensagem a uma fila. Verificar também as devoluções reduz o risco de informar sucesso indevidamente.
- **Alternativas consideradas** Publicar primeiro permitiria o consumo antes da inserção. Excluir o pedido após esgotar o tempo de espera poderia remover um pedido já enfileirado. O padrão Transactional Outbox, com um indicador de publicação pendente no próprio documento e um processo de envio, permitiria recuperação automática. Exigiria consultas periódicas, tratamento de duplicidades e coordenação com a confirmação síncrona. Reavaliar essa opção se a recuperação sem intervenção humana se tornar obrigatória.
- **Vantagens** Condição de sucesso explícita e registro persistente para orientar a recuperação.
- **Desvantagens** Uma interrupção após a inserção pode deixar o pedido em CRIADO indefinidamente, mesmo sem registro da falha nos logs. A perda de confirmações pode levar a entregas duplicadas. Repetir o POST pode gerar outro identificador. O sucesso da requisição depende da disponibilidade do RabbitMQ.
- **Considerações de segurança** Restringir o reenvio aos operadores. Registrar identificadores e etapas sem incluir credenciais ou corpos de requisições. Limitar as publicações simultâneas e associar cada resultado à requisição correspondente.
- **Situação** Aceita para o teste técnico.

<a id="adr-004"></a>

## ADR-004 — Manter PROCESSANDO na mensagem e confirmar o consumo após a conclusão

- **Contexto** A tabela de dados lista três estados, enquanto as instruções do Worker descrevem a transição direta de CRIADO para PROCESSADO. Uma interrupção pode provocar reentregas.
- **Decisão** Usar PROCESSANDO apenas no evento. Validar o evento, aguardar dois segundos e atualizar atomicamente o pedido para PROCESSADO, filtrando por order_id e status CRIADO. Confirmar o consumo após a gravação bem-sucedida ou após verificar que o pedido já está PROCESSADO. Usar confirmações manuais e prefetch de uma mensagem por Worker.
- **Justificativa** A transição explícita nas instruções do Worker tem precedência sobre a lista de valores possíveis. A atualização condicional preserva o estado final em caso de reentrega.
- **Alternativas consideradas** Persistir PROCESSANDO exigiria outra gravação e o tratamento de um estado intermediário na recuperação. A confirmação antecipada poderia causar perda de trabalho. Uma atualização incondicional poderia sobrescrever estados inesperados.
- **Vantagens** Dispensa a recuperação de estados intermediários. O reenvio preserva pedidos concluídos.
- **Desvantagens** O banco não distingue pedidos na fila daqueles em processamento. A simulação pode se repetir. Cada Worker processa, no máximo, cerca de um pedido a cada dois segundos.
- **Considerações de segurança** Validar o UUID e o status antes do processamento. Rejeitar mensagens malformadas sem recolocá-las na fila. Aguardar entre tentativas em caso de falhas transitórias para evitar repetições em alta frequência.
- **Situação** Transição substituída pela [ADR-018](#adr-018).

<a id="adr-005"></a>

## ADR-005 — Centralizar a configuração no módulo trilia

- **Contexto** Os dois executáveis compartilham configurações e ainda não há endereço remoto definido para o módulo.
- **Decisão** Usar um módulo local trilia, com pontos de entrada em cmd e configuração tipada em internal/config. Ler as onze variáveis do ambiente uma vez por processo. Exigir os dois endereços de conexão e aplicar padrões aos demais campos apenas quando ausentes. Validar o conjunto completo antes de iniciar.
- **Justificativa** Uma configuração comum evita diferenças entre os executáveis e permite executar testes sem serviços externos.
- **Alternativas consideradas** Duplicar a leitura em cada executável ou adicionar uma biblioteca para carregar arquivos .env.
- **Vantagens** Sem dependências externas e com erros de configuração detectados na inicialização.
- **Desvantagens** Uma opção inválida da API também impede o início do Worker. A validação sintática das URLs não comprova conectividade.
- **Considerações de segurança** Informar apenas o nome da variável e a restrição violada. Excluir arquivos locais de ambiente do Git e do contexto de build.
- **Situação** Aceita. A validação foi ampliada na [ADR-021](#adr-021).

<a id="adr-006"></a>

## ADR-006 — Emitir logs JSON com log/slog

- **Contexto** Os processos precisam de logs distinguíveis em um ambiente compartilhado.
- **Decisão** Criar um logger por processo com o campo service, saída padrão e nível definido por LOG_LEVEL. Usar nível INFO por padrão e registrar falhas de configuração antes de iniciar o serviço.
- **Justificativa** A biblioteca padrão já permite filtrar eventos e identificar sua origem.
- **Alternativas consideradas** Logs em texto livre ou uma biblioteca externa de logging.
- **Vantagens** Formato uniforme e fácil de consultar.
- **Desvantagens** A leitura direta no terminal é mais verbosa.
- **Considerações de segurança** Registrar apenas campos selecionados, sem imprimir a configuração, as URLs ou erros brutos de análise de credenciais.
- **Situação** Aceita.

<a id="adr-007"></a>

## ADR-007 — Controlar o encerramento com contextos e sinais

- **Contexto** A execução local e os contêineres precisam responder a SIGINT e SIGTERM.
- **Decisão** Usar signal.NotifyContext nos dois processos. Na configuração inicial, a API escuta apenas na interface local e usa http.Server.Shutdown com um contexto independente limitado por SHUTDOWN_TIMEOUT. O Worker encerra ao receber o cancelamento, pois ainda não mantém recursos abertos.
- **Justificativa** O contexto do sinal já está cancelado quando começa o encerramento. Um novo prazo permite concluir requisições em andamento.
- **Alternativas consideradas** Encerrar imediatamente ao receber o sinal ou aguardar sem limite.
- **Vantagens** Interrupção previsível e tempo limitado para a API encerrar.
- **Desvantagens** Requisições ainda ativas após o prazo podem ser interrompidas. A execução em contêiner exige ajustar o endereço de escuta da API.
- **Considerações de segurança** Limitar os tempos de leitura, escrita e ociosidade. A configuração inicial do servidor não expunha rotas de negócio.
- **Situação** Encerramento do Worker atualizado pela [ADR-019](#adr-019).

<a id="adr-008"></a>

## ADR-008 — Separar as imagens da API e do Worker

- **Contexto** A API e o Worker precisam de Dockerfiles separados para que cada imagem compile apenas o executável correspondente. Esta decisão substitui apenas a escolha de arquivo único da [ADR-001](#adr-001).
- **Decisão** Compilar cada comando em golang:1.27-alpine com CGO desativado, cache de módulos separado do código e cache de compilação do BuildKit. Copiar o binário e os certificados CA para scratch.
- **Justificativa** Cada serviço precisa de um único executável estático. A imagem oficial do Go fornece o compilador e os certificados.
- **Alternativas consideradas** Um arquivo com dois alvos ou Alpine também na execução.
- **Vantagens** Builds independentes e imagens finais sem shell ou compilador.
- **Desvantagens** As receitas precisam ser mantidas em conjunto. A depuração depende de logs. As tags de série recebem atualizações de correção.
- **Considerações de segurança** Usar UID e GID 65532, sistema de arquivos somente leitura, sem capacidades adicionais ou elevação de privilégios. Manter segredos fora do build.
- **Situação** Aceita. A versão do Go foi atualizada na [ADR-022](#adr-022) e o contexto de build na [ADR-026](#adr-026).

<a id="adr-009"></a>

## ADR-009 — Isolar a infraestrutura local e persistir os dados

- **Contexto** O ambiente precisa iniciar sem preparação manual e preservar dados ao recriar contêineres.
- **Decisão** Usar imagens oficiais mongo:8.0 e rabbitmq:4.3, volumes nomeados e hostname estável para o broker. Usar o DNS da rede padrão do projeto. Configurar HTTP_HOST como 0.0.0.0 no contêiner e publicar HTTP apenas em 127.0.0.1. Fora do Compose, manter a escuta local da ADR-007.
- **Justificativa** A série 8.0 tem [suporte previsto até outubro de 2029](https://www.mongodb.com/legal/support-policy/lifecycles). A série 4.3 oferece as ferramentas de diagnóstico necessárias sem painel administrativo. O hostname preserva a identidade do nó.
- **Alternativas consideradas** Publicar portas administrativas, usar tags latest ou armazenar dados somente no contêiner.
- **Vantagens** Acesso interno pelos nomes dos serviços e persistência independente dos contêineres.
- **Desvantagens** O acesso administrativo requer docker compose exec. A rede padrão permite tráfego de saída.
- **Considerações de segurança** As aplicações recebem apenas o usuário com readWrite no banco escolhido e o usuário dedicado do RabbitMQ. As senhas de desenvolvimento são substituíveis pelo ambiente e visíveis a quem controla o Docker. O usuário inicial do broker tem privilégios administrativos locais. Não usar esses padrões em produção.
- **Situação** Aceita. A [ADR-023](#adr-023) removeu as tags administrativas na criação de novos volumes do broker.

<a id="adr-010"></a>

## ADR-010 — Aguardar as dependências na inicialização

- **Contexto** Um processo iniciado pode ainda estar preparando usuários e abrindo portas.
- **Decisão** Exigir service_healthy para ambas as dependências. Testar autenticação e ping no MongoDB pelo nome do serviço e verificar o nó e os listeners do RabbitMQ. Usar unless-stopped na infraestrutura e on-failure com três tentativas nos executáveis.
- **Justificativa** O endereço do serviço evita testar apenas o MongoDB temporário de inicialização em loopback. Limitar reinícios dos executáveis facilita identificar configurações inválidas.
- **Alternativas consideradas** Esperas fixas ou dependência apenas da ordem de criação.
- **Vantagens** Inicialização condicionada a verificações reais, com prazos e tentativas limitados.
- **Desvantagens** As sondagens consomem recursos e não garantem disponibilidade contínua. Um estado unhealthy por si só não reinicia o contêiner.
- **Considerações de segurança** Ler a senha do MongoDB no ambiente do processo de verificação, sem interpolá-la na linha de comando. Não expor endpoints de diagnóstico.
- **Situação** Aceita.

<a id="adr-011"></a>

## ADR-011 — Criar pedidos com dados controlados pelo servidor

- **Contexto** A ADR-002 define os tipos de entrada. Precisamos limitar o produto e preservar o instante de criação após a leitura.
- **Decisão** Receber apenas product e quantity em CreateInput. Remover espaços externos, aceitar de 1 a 200 pontos de código Unicode em UTF-8 válido e exigir int64 positivo. Gerar UUID v4 com google/uuid, status CRIADO e time.Time UTC truncado em milissegundos.
- **Justificativa** O limite comporta nomes descritivos sem penalizar acentos pelo número de bytes. UUID v4 dispensa coordenação entre processos. A precisão coincide com a data BSON, que armazena milissegundos desde a época Unix, sem fuso.
- **Alternativas consideradas** Usar o documento inteiro como entrada, contar bytes ou persistir datas como texto.
- **Vantagens** Contrato de entrada restrito e igualdade temporal após persistência.
- **Desvantagens** Perda de precisão submilissegundo. Um símbolo visual pode ocupar vários pontos de código.
- **Considerações de segurança** O servidor define os campos internos. A entrada não inclui filtros, identificador, data nem status.
- **Situação** Aceita.

<a id="adr-012"></a>

## ADR-012 — Persistir pedidos com o driver oficial e conclusão atômica

- **Contexto** As ADRs 002 e 004 exigem unicidade e proteção contra reentregas concorrentes.
- **Decisão** Definir OrderRepository com Insert, FindByID e MarkProcessed. Cada processo abre um cliente do driver oficial v2, valida com Ping e garante o índice único de order_id antes de iniciar. A criação do índice cria a coleção ausente. Atualizar apenas o documento com o ID indicado e status CRIADO. Se nenhum corresponder, consultar o ID para distinguir conclusão anterior, ausência e estado inválido.
- **Justificativa** O índice protege a unicidade entre instâncias. Uma única atualização condicional impede regressões sem transações. O contrato específico dispensa expor BSON ou um atualizador genérico.
- **Alternativas consideradas** Criar a coleção após listar as existentes, ler antes de gravar, usar ORM ou incluir operações administrativas na interface.
- **Vantagens** Inicialização repetível, pool por processo e conclusão idempotente.
- **Desvantagens** A reentrega exige leitura adicional. Índices conflitantes ou duplicatas impedem o início. As dependências elevaram o mínimo do módulo para Go 1.25.
- **Considerações de segurança** Limitar operações a cinco segundos, respeitar prazos menores do chamador e usar prazo independente para desconexão. Usar filtros fixos e erros sanitizados.
- **Situação** Transição substituída pela [ADR-018](#adr-018). O contrato do repositório foi revisto na [ADR-025](#adr-025).

<a id="adr-013"></a>

## ADR-013 — Rotear pedidos pela exchange padrão

- **Contexto** Cada mensagem tem um único destino, a fila `orders.processing`. Mensagens com falhas definitivas precisam ficar disponíveis para análise.
- **Decisão** Declarar orders.dead-letter e orders.processing como filas de quorum duráveis. Usar a exchange padrão com o nome da fila como chave, JSON persistente com UUID v4 e PROCESSANDO, mandatory e confirmação positiva sem devolução. Habilitar dead-lettering com confirmação e overflow reject-publish na origem.
- **Justificativa** O roteamento direto dispensa bindings adicionais. Persistência e durabilidade permitem recuperação após reinícios normais. A confirmação de transferência reduz perdas se a DLQ estiver indisponível.
- **Alternativas consideradas** Exchange personalizada, filas clássicas e descarte após falha.
- **Vantagens** Topologia pequena e falhas disponíveis para inspeção.
- **Desvantagens** Quorum em um nó não oferece redundância. A DLQ exige acompanhamento e ocupa disco. Filas antigas não são migradas.
- **Considerações de segurança** Não publicar produto, quantidade ou credenciais. Restringir o acesso à DLQ, que pode conter entradas externas inválidas.
- **Situação** Aceita. Complementa a ADR-003.

<a id="adr-014"></a>

## ADR-014 — Isolar as confirmações por publicação

- **Contexto** Requisições simultâneas e confirmações atrasadas podem misturar resultados.
- **Decisão** Compartilhar a conexão por processo e abrir um channel exclusivo por publicação, com até oito publicações simultâneas e prazo total de cinco segundos. Verificar devoluções antes de aceitar o ACK. Usar heartbeat e sinalizar perda da conexão ao processo para reinício pelo Compose conforme ADR-010.
- **Justificativa** Cada channel tem apenas uma mensagem em trânsito. Um resultado atrasado não pode confirmar outra publicação.
- **Alternativas consideradas** Serializar todas as requisições ou manter um pool com correlação por sequência.
- **Vantagens** Concorrência limitada sem mapa de confirmações.
- **Desvantagens** Mais viagens ao broker. Um timeout tem resultado incerto. Não republicar automaticamente. A recuperação por reinício tem tentativas limitadas.
- **Considerações de segurança** Usar prazos, fechar a conexão no encerramento e devolver erros sem URLs ou corpos.
- **Situação** Aceita. A [ADR-023](#adr-023) limita a duração de bloqueios no transporte.

<a id="adr-015"></a>

## ADR-015 — Limitar reentregas no RabbitMQ

- **Contexto** A ADR-004 exige ACK manual depois da persistência. Falhas permanentes não devem bloquear outros pedidos.
- **Decisão** Usar prefetch 1. Rejeitar mensagens inválidas e falhas permanentes sem reenvio. Para falhas transitórias, usar basic.reject com requeue, limite de duas reentregas e atraso de 1 a 2 segundos no broker. Cancelamento deixa a entrega sem ACK.
- **Justificativa** Nas [filas de quorum do RabbitMQ 4.3](https://www.rabbitmq.com/docs/quorum-queues), basic.reject contabiliza falhas para o limite e basic.nack com requeue permite devoluções ilimitadas.
- **Alternativas consideradas** Repetir indefinidamente em memória ou republicar com contador próprio.
- **Vantagens** Contagem mantida pelo broker e isolamento de mensagens problemáticas.
- **Desvantagens** Requer RabbitMQ 4.3. Falhas prolongadas exigem recuperação manual da DLQ. Perder o ACK pode repetir uma operação já persistida.
- **Considerações de segurança** Validar a mensagem antes do callback e registrar falhas sem dados brutos. Não reenviar a DLQ automaticamente.
- **Situação** Aceita. Complementa a ADR-004.

<a id="adr-016"></a>

## ADR-016 — Registrar a publicação pendente no documento do pedido

- **Contexto** A ADR-003 preserva pedidos após falhas. Com o Worker parado, o status CRIADO também identifica pedidos publicados corretamente.
- **Decisão** Incluir publication_pending=true na inserção. Após confirmação positiva sem devolução, atualizar apenas esse campo para false. Em falha ou incerteza na publicação, retornar 503, manter o documento e registrar etapa, identificador e categoria segura do erro. Se só a atualização do marcador falhar, registrar a falha e manter o 201, pois a inserção e a publicação já foram confirmadas. A recuperação é manual.
- **Justificativa** Um único documento vincula a intenção de publicar ao pedido mesmo se o processo cair antes de emitir logs. Evitar uma nova tentativa de criação por falha de manutenção do marcador reduz duplicações.
- **Alternativas consideradas** Usar apenas CRIADO, apagar o registro após timeout ou adicionar um publicador automático com coordenação de concorrência.
- **Vantagens** Consulta direta das pendências sem serviço extra. A atualização do marcador não sobrescreve o status do Worker.
- **Desvantagens** Uma gravação adicional. Uma confirmação perdida pode deixar um falso positivo. Não há transação entre sistemas nem deduplicação de POSTs.
- **Considerações de segurança** Manter o marcador fora do contrato HTTP. Não registrar corpo, credenciais ou erros brutos. Restringir a recuperação a operadores.
- **Situação** Aceita. Complementa a [ADR-003](#adr-003).

<a id="adr-017"></a>

## ADR-017 — Expor criação, consulta e diagnóstico com net/http

- **Contexto** A API precisa validar os dados de entrada e permitir que o cliente verifique a criação do pedido mesmo com o Worker parado.
- **Decisão** Usar ServeMux, DTO CreateInput e JSON limitado a 16 KiB com chaves exatas e únicas. Responder 201 com order_id e status inicial. Consultar o pedido por UUID v4. Separar a saúde do processo da prontidão, que verifica Ping do MongoDB e o estado local da conexão AMQP.
- **Justificativa** A biblioteca padrão atende às quatro rotas. A consulta permite observar o estado sem acesso administrativo. A prontidão não precisa publicar eventos artificiais.
- **Alternativas consideradas** Framework HTTP, decodificação no documento persistido ou apenas uma rota de diagnóstico.
- **Vantagens** Testes com httptest e dependências pequenas injetadas manualmente.
- **Desvantagens** A prontidão não garante roteamento nem detecta toda falha antes do heartbeat. A consulta não controla a titularidade do pedido.
- **Considerações de segurança** Uso local sem autenticação ou CORS permissivo. Limitar entrada, tempos e cabeçalhos. Expor apenas erros JSON controlados.
- **Situação** Aceita.

<a id="adr-018"></a>

## ADR-018 — Persistir as duas transições e recuperar simulações interrompidas

- **Contexto** O MongoDB precisa registrar o estado PROCESSANDO. O Worker deve conseguir recuperar pedidos interrompidos mesmo após o esgotamento das reentregas previstas na [ADR-015](#adr-015).
- **Decisão** Localizar o pedido por UUID. Alterar CRIADO para PROCESSANDO em uma escrita condicional que também grava processing_due_at. Após a espera cancelável, alterar somente PROCESSANDO para PROCESSADO e remover o prazo. Repetir a simulação ao reencontrar PROCESSANDO e aceitar PROCESSADO sem nova escrita. A cada dez segundos, concluir simulações cujo prazo venceu há pelo menos dez segundos. Usar o relógio do MongoDB e filtros por estado.
- **Justificativa** O único trabalho simulado é a passagem do tempo. O prazo persistido permite recuperar o estado mesmo se não houver outra entrega. A atualização é atômica por documento.
- **Alternativas consideradas** Descartar PROCESSANDO perderia trabalho. Bloqueios distribuídos e renovação de concessões seriam excessivos para uma espera sem efeitos externos.
- **Vantagens** Sem regressão, sem serviço adicional e sem necessidade de exclusão mútua entre consumidores.
- **Desvantagens** Duplicatas concorrentes podem repetir a espera. Uma varredura pode concluir um pedido em paralelo com uma reentrega. Requer Worker e banco disponíveis. Não usar essa conclusão por tempo para cobranças ou outras operações reais.
- **Considerações de segurança** O prazo é interno e definido pelo servidor. A recuperação não consome a DLQ nem altera CRIADO. Conferir o estado antes de qualquer reenvio manual.
- **Situação** Aceita. Substitui as transições das ADRs 004 e 012.

<a id="adr-019"></a>

## ADR-019 — Separar interrupção da entrada e cancelamento do trabalho

- **Contexto** A ADR-007 previa um Worker ocioso. Agora uma entrega pode estar em andamento ao receber SIGINT ou SIGTERM.
- **Decisão** Usar um consumidor sequencial com prefetch 1. Parar de iniciar entregas no sinal e permitir que a atual termine até SHUTDOWN_TIMEOUT. Cancelar a espera e as operações restantes ao expirar. Fechar o canal sem ACK do trabalho incompleto. Manter a ADR-015 para falhas transitórias e permanentes.
- **Justificativa** O ACK só é seguro após persistência ou confirmação de conclusão anterior. A perda da conexão pode repetir a entrega.
- **Alternativas consideradas** Cancelamento imediato, espera ilimitada ou goroutine por entrega.
- **Vantagens** Concorrência limitada e desligamento previsível.
- **Desvantagens** Vazão limitada por instância. O fechamento de recursos também exige tempo. Uma DLQ pode conter eventos de pedidos recuperados.
- **Considerações de segurança** Validar o evento antes de acessar o banco e registrar apenas identificadores válidos e categorias de falha.
- **Situação** Aceita. Atualiza a ADR-007 e mantém o limite de duas reentregas da ADR-015. A [ADR-025](#adr-025) detalha o encerramento após perda da conexão.

<a id="adr-020"></a>

## ADR-020 — Separar verificações locais, integrações e fluxo completo

- **Contexto** POST confirmado, armazenamento e consumo podem funcionar isoladamente e falhar em conjunto. Interrupções deliberadas não podem atingir dados de desenvolvimento.
- **Decisão** Manter testing, httptest e os testes de integração optativos com nomes aleatórios. Usar a tag e2e para um teste HTTP com prazo e para cenários em um projeto Compose com UUID próprio. Publicar portas temporárias somente no loopback desse projeto, com credenciais aleatórias. Limpar apenas os recursos do projeto criado pelo teste. Consultar estados observáveis com prazos, inclusive durante interrupções.
- **Justificativa** O Worker parado permite provar que o POST não depende do processamento. Repetir o mesmo evento e consultar o banco permite verificar a reconciliação manual sem criar outro pedido. As bibliotecas do projeto e a CLI do Docker são suficientes.
- **Alternativas consideradas** Simular o broker, usar uma instalação compartilhada para falhas ou exigir um framework de contêineres.
- **Vantagens** Suíte unitária rápida e cenários com serviços reais reproduzíveis sem acesso aos volumes do desenvolvedor.
- **Desvantagens** O teste completo exige Docker local, imagens, memória e tempo de inicialização. A cobertura da suíte padrão não mede os processos em contêineres.
- **Considerações de segurança** Não carregar .env do usuário no ambiente isolado. Não exibir URIs, senhas nem documentos inteiros em falhas. O teste HTTP avulso cria um pedido no ambiente indicado.
- **Situação** Aceita.

<a id="adr-021"></a>

## ADR-021 — Rejeitar contratos ambíguos e testar prazos sem espera real

- **Contexto** Os testes reproduziram a aceitação de portas duplicadas em URLs e de mensagens com mais de um valor para o identificador ou o status. Uma leitura HTTP de PROCESSADO também pode preceder a confirmação observável no broker.
- **Decisão** Validar host e porta com net.SplitHostPort quando houver porta explícita. Ler as chaves do evento com json.Decoder, rejeitar repetições e variações de caixa dos campos de contrato e manter a compatibilidade com metadados extras. Usar testing/synctest para a espera do Worker e a resposta HTTP bloqueada por confirmação. Aguardar as métricas das filas separadamente no teste real.
- **Justificativa** Um evento deve identificar um único pedido. O relógio virtual permite testar o instante exato da conclusão. A persistência do estado e o ACK são operações diferentes.
- **Alternativas consideradas** Aceitar a última chave recebida, comparar a ordem textual do JSON ou usar pausas fixas antes de verificar o resultado.
- **Vantagens** Falhas explícitas e testes menos sensíveis à carga da máquina.
- **Desvantagens** Validação mais estrita para produtores externos e dependência de Go 1.25 nos testes.
- **Considerações de segurança** Rejeitar entradas ambíguas sem registrar credenciais ou o corpo da mensagem.
- **Situação** Aceita. Complementa as ADRs 005, 013 e 020.

<a id="adr-022"></a>

## ADR-022 — Exigir correções de segurança e confirmações de escrita

- **Contexto** O govulncheck identificou GO-2026-7052, GO-2026-7051, GO-2026-7049 e GO-2026-7038 com Go 1.27.4. A URI aceita opções de escrita sem confirmação e leituras secundárias potencialmente atrasadas.
- **Decisão** Exigir Go 1.27.5 ou superior, atualizar x/net e rejeitar escrita sem confirmação e leitura fora do primário na abertura do repositório.
- **Justificativa** Uma leitura atrasada pode classificar um pedido recente como inexistente e enviá-lo à DLQ. A API e o Worker precisam saber se a escrita foi aceita.
- **Alternativas consideradas** Sobrescrever opções silenciosamente ou depender dos padrões do driver.
- **Vantagens** Falha explícita antes de iniciar o serviço e versão mínima verificável.
- **Desvantagens** Exige atualização da ferramenta local e impede distribuir leituras entre réplicas.
- **Considerações de segurança** Erros de configuração omitem a URI. Alcançabilidade estática não demonstra exploração.
- **Situação** Aceita. Complementa ADR-012 e atualiza o requisito de versão das ADRs 005 e 021.

<a id="adr-023"></a>

## ADR-023 — Reduzir privilégios e limitar bloqueios de publicação

- **Contexto** A conta inicial do RabbitMQ recebeu a tag administrator. O prazo do chamador não libera uma vaga presa em uma chamada AMQP síncrona.
- **Decisão** Criar a conta sem tags, limitar mensagens a 64 KiB no broker local e interromper o transporte da API se uma publicação permanecer bloqueada por dois períodos de cinco segundos.
- **Justificativa** Os eventos são pequenos e as oito vagas precisam voltar a ficar disponíveis mesmo quando o broker mantém o heartbeat sem concluir uma operação.
- **Alternativas consideradas** Uma conexão por pedido ou reiniciar a cada cancelamento HTTP.
- **Vantagens** Limites independentes do cliente e preservação do fluxo normal de confirmações.
- **Desvantagens** Uma falha prolongada afeta todas as publicações em voo. A API depende de reinício e reconciliação manual dos marcadores pendentes.
- **Considerações de segurança** A conta continua compartilhada com permissões no vhost local. Volumes existentes exigem revisão explícita das tags.
- **Situação** Aceita. Complementa ADR-009 e ADR-014.

<a id="adr-024"></a>

## ADR-024 — Verificar mudanças no GitHub Actions

- **Contexto** A análise local depende da versão do Go e de execução manual. O Compose consome mais tempo que os testes unitários.
- **Decisão** Executar formatação, verificação de módulos, vet, testes, detector de corridas, build e govulncheck em push e pull request. Reservar TestCompose para pull requests em runner hospedado.
- **Justificativa** O ensaio inclui falhas reais das dependências sem duplicar esse custo a cada push de uma revisão.
- **Alternativas consideradas** Subir serviços em toda execução, manter apenas testes unitários ou adicionar staticcheck sem uma regra adicional prioritária.
- **Vantagens** Versão do Go definida no módulo, cache por go.sum e falha visível em qualquer verificação.
- **Desvantagens** O ensaio depende do Docker e do registro de imagens. O scanner depende da base pública e não cobre pacotes do sistema operacional.
- **Considerações de segurança** Actions fixadas por SHA, leitura do conteúdo, sem credenciais persistidas, segredos adicionais ou deploy. Revisar as versões periodicamente.
- **Situação** Aceita.

<a id="adr-025"></a>

## ADR-025 — Manter um contrato por consumidor e encerrar o consumo antes do repositório

- **Contexto** OrderRepository só participava de uma verificação de compilação. O Worker repetia três métodos e podia encerrar o cliente MongoDB durante a saída do consumidor ao perder a conexão.
- **Decisão** Usar OrderRepository com as três operações do Worker, manter a interface da API no próprio pacote e aplicar CanTransitionTo antes da gravação inicial. Na desconexão, cancelar o trabalho e aguardar a saída do consumidor por até um segundo.
- **Justificativa** A dependência real já verifica a implementação na compilação. O cancelamento deve propagar antes do fechamento dos recursos.
- **Alternativas consideradas** Unificar todas as operações em uma interface ampla ou aguardar indefinidamente.
- **Vantagens** Menos duplicação, testes com dependências pequenas e saída limitada.
- **Desvantagens** Se a espera expirar, o encerramento ainda pode interromper uma operação.
- **Considerações de segurança** Os filtros atômicos no MongoDB continuam obrigatórios. Entregas incompletas ficam sujeitas a reentrega.
- **Situação** Aceita. Atualiza ADR-012 e ADR-019.

<a id="adr-026"></a>

## ADR-026 — Restringir o contexto de build e registrar riscos das imagens locais

- **Contexto** Na revisão de 31/12/2026, o Trivy 0.77.0 encontrou uma ocorrência Critical e 91 High em mongo:8.0, duas High em rabbitmq:4.3 e três High no compilador golang:1.27.5-alpine. As contagens incluem repetições por pacote e executável. A ocorrência Critical CVE-2025-68121 corresponde à biblioteca crypto/tls embutida em gosu. Não foi demonstrado uso do caminho vulnerável.
- **Decisão** Enviar ao build apenas fontes Go de aplicação e arquivos do módulo, ignorar chaves privadas comuns no Git e manter as imagens oficiais consultadas para o ambiente local. Reavaliar os alertas antes de qualquer uso externo.
- **Justificativa** Os digests consultados de MongoDB e RabbitMQ já correspondiam às tags locais. Alterar binários internos de imagens de terceiros exige uma estratégia própria de manutenção. O estágio scratch recebe somente binário e certificados.
- **Alternativas consideradas** Reconstruir as imagens dos fornecedores, trocar a distribuição sem validar compatibilidade ou ignorar os alertas de ferramentas auxiliares.
- **Vantagens** Menor exposição de arquivos locais e manutenção do fluxo de inicialização e persistência testado.
- **Desvantagens** Vulnerabilidades permanecem nas bases e ferramentas, inclusive nos pacotes login e passwd e no BusyBox do compilador. Tags podem mudar. O resultado vale apenas para as imagens examinadas.
- **Considerações de segurança** O Trivy não reportou ocorrências nas duas imagens finais. Isso não exclui falhas de lógica ou de configuração. As credenciais públicas, os privilégios no vhost e a ausência de TLS e autenticação HTTP restringem o uso a ambiente local confiável.
- **Situação** Aceita exclusivamente para desenvolvimento local. Complementa ADR-008 e ADR-009.

<a id="adr-027"></a>

## ADR-027 — Publicar evidências reproduzíveis da entrega

- **Contexto** O README deve orientar o avaliador em inglês. O histórico de decisões e a arquitetura permanecem ignorados pelo Git por escolha do projeto.
- **Decisão** Manter no README os comandos, contratos e limites essenciais e versionar uma matriz e um guia técnico em português. Separar resultados da suíte padrão, integrações e testes externos.
- **Justificativa** Uma cópia do repositório precisa ser utilizável sem documentos locais, credenciais particulares ou PDF interno.
- **Alternativas consideradas** Remover as exclusões anteriores do Git ou depender de links para arquivos ausentes no clone.
- **Vantagens** Cada requisito aponta para uma evidência e o avaliador consegue reproduzir o fluxo.
- **Desvantagens** Contratos e comandos devem ser mantidos sincronizados entre os documentos.
- **Considerações de segurança** Usar somente exemplos sintéticos, preservar os volumes existentes e excluir dados de acesso dos resultados.
- **Situação** Aceita. A documentação de decisões passou a ser reunida neste arquivo. O guia separado e a matriz citados no registro original não fazem parte da estrutura atual.
