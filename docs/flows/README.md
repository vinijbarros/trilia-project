# Fluxos do Trilia

Os diagramas mostram a arquitetura e as etapas do projeto. A API publica eventos e o Worker persiste os três estados do pedido. A versão inicial não inclui o marcador de publicação nem a fila de mensagens rejeitadas.

| Diagrama | Imagem | Fonte editável |
| --- | --- | --- |
| Arquitetura geral | [PNG](01-overview.png) | [Mermaid](source/01-overview.mmd) |
| Falhas entre gravação e publicação | [PNG](02-dual-write.png) | [Mermaid](source/02-dual-write.mmd) |
| Infraestrutura Docker Compose | [PNG](03-containers.png) | [Mermaid](source/03-containers.mmd) |
| Compilação das imagens | [PNG](04-build.png) | [Mermaid](source/04-build.mmd) |
| Domínio e repositório | [PNG](05-repository.png) | [Mermaid](source/05-repository.mmd) |
| Inicialização e encerramento | [PNG](06-startup.png) | [Mermaid](source/06-startup.mmd) |
| Transição de status | [PNG](07-status.png) | [Mermaid](source/07-status.mmd) |
| Mensageria, retentativas e DLQ | [PNG](08-messaging.png) | [Mermaid](source/08-messaging.mmd) |
| Confirmações de publicação | [PNG](09-confirms.png) | [Mermaid](source/09-confirms.mmd) |
| Publicações concorrentes | [PNG](10-concurrency.png) | [Mermaid](source/10-concurrency.mmd) |
| Criação pela API REST | [PNG](11-create-order.png) | [Mermaid](source/11-create-order.mmd) |
| Fluxo completo da arquitetura | [PNG](12-end-to-end.png) | [Mermaid](source/12-end-to-end.mmd) |
| Fluxo inicial do passo 1 | [PNG](13-initial-design.png) | [Mermaid](source/13-initial-design.mmd) |
