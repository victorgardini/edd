# Guia de estudo: Event Log, Outbox, Concorrência e Kafka em Python

## Objetivo

Construir, passo a passo, um sistema de pagamentos em Python para entender na prática:

1. Event Log no PostgreSQL.
2. Outbox Pattern.
3. Concorrência com múltiplos publishers e consumers.
4. Idempotência e entrega `at-least-once`.
5. CDC como evolução conceitual.
6. Kafka como infraestrutura de eventos em um sistema mais robusto.

A ideia é começar com a solução mais simples possível e aumentar a complexidade somente quando houver uma necessidade arquitetural clara.

---

# 1. O problema que vamos resolver

Imagine um serviço de pagamentos que recebe:

```text
POST /payments
````

Exemplo:

```json
{
  "order_id": "order-123",
  "amount": 100.00,
  "currency": "BRL"
}
```

Ao criar um pagamento, precisamos:

* persistir o estado do pagamento;
* registrar que algo aconteceu;
* permitir que outros componentes reajam ao evento;
* evitar processamentos duplicados;
* sobreviver a falhas entre banco e mensageria.

O evento principal será:

```text
PaymentCreated
```

Depois podemos evoluir para:

```text
PaymentCreated
PaymentAuthorized
PaymentCaptured
PaymentFailed
PaymentRefunded
```

---

# 2. Modelo mental fundamental

Antes de implementar, diferencie quatro conceitos.

## 2.1 Estado

Representa a situação atual do pagamento:

```text
payments
--------------------------------
id       status       version
p-1      captured     3
```

## 2.2 Event Log

Registra fatos que aconteceram:

```text
events
---------------------------------------------------------
id   aggregate   version   type               payload
1    p-1         1         PaymentCreated     {...}
2    p-1         2         PaymentAuthorized  {...}
3    p-1         3         PaymentCaptured    {...}
```

O log é normalmente append-only: novos eventos são adicionados, em vez de alterar eventos antigos.

## 2.3 Outbox

É uma técnica para garantir que a alteração de estado e a intenção de publicar um evento sejam persistidas na mesma transação.

```text
BEGIN
  UPDATE payments
  INSERT outbox
COMMIT
```

Um relay posterior publica o evento no broker.

## 2.4 Kafka

Kafka é uma infraestrutura especializada em log distribuído e consumo de eventos.

Ele oferece capacidades que um PostgreSQL comum não foi projetado para fornecer, como:

* particionamento;
* consumer groups;
* retenção;
* offsets;
* alto throughput;
* replicação;
* distribuição de carga.

---

# 3. Pré-requisitos

Conhecimentos desejáveis:

* Python 3.12+;
* FastAPI;
* PostgreSQL;
* SQL e transações;
* Docker e Docker Compose;
* conceitos básicos de concorrência;
* HTTP;
* JSON.

Para a etapa Kafka, estudar também:

* partitions;
* offsets;
* consumer groups;
* ordering;
* replication;
* delivery semantics.

---

# 4. Estrutura geral do projeto

Sugestão:

```text
payment-events-study/
├── README.md
├── docker-compose.yml
├── pyproject.toml
├── migrations/
│   └── 001_initial.sql
├── shared/
│   ├── db.py
│   ├── models.py
│   ├── events.py
│   └── idempotency.py
├── simple/
│   ├── publisher/
│   │   └── main.py
│   └── consumer/
│       └── main.py
├── scalable/
│   ├── publisher/
│   │   └── main.py
│   └── consumer/
│       └── main.py
└── kafka/
    ├── publisher/
    │   └── main.py
    ├── consumer/
    │   └── main.py
    └── docker-compose.kafka.yml
```

Não implemente tudo de uma vez.

Cada etapa deve funcionar antes de começar a próxima.

---

# 5. Etapa 1 — Sistema simples

## Objetivo

Criar:

```text
                 PostgreSQL
                     │
                     │
          ┌──────────┴──────────┐
          │                     │
       payments              events
          │                     │
          └──────────┬──────────┘
                     │
                     ▼
               1 Consumer
```

Teremos:

* 1 publisher/web server;
* 1 consumer/web server;
* PostgreSQL;
* uma tabela de pagamentos;
* uma tabela de eventos;
* polling simples.

Neste primeiro exercício, não use Kafka e não use múltiplos workers.

---

# 6. Banco da etapa 1

Criar uma tabela de pagamentos:

```sql
CREATE TABLE payments (
    id UUID PRIMARY KEY,
    order_id TEXT NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    currency TEXT NOT NULL,
    status TEXT NOT NULL,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Criar o event log:

```sql
CREATE TABLE events (
    id BIGSERIAL PRIMARY KEY,
    aggregate_id UUID NOT NULL,
    aggregate_version BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (aggregate_id, aggregate_version)
);
```

Criar índice para leitura sequencial:

```sql
CREATE INDEX idx_events_id ON events(id);
```

---

# 7. Publisher da etapa 1

Endpoint:

```text
POST /payments
```

Fluxo:

```text
HTTP request
    │
    ▼
validar dados
    │
    ▼
BEGIN
    │
    ├── INSERT payments
    │
    └── INSERT events(PaymentCreated)
    │
COMMIT
    │
    ▼
HTTP 201
```

O ponto mais importante é que pagamento e evento sejam gravados na mesma transação.

Pergunta para estudar:

> O que acontece se o INSERT de `events` falhar depois que `payments` foi inserido?

Resposta esperada:

A transação deve sofrer rollback e o pagamento não deve ficar parcialmente criado.

---

# 8. Consumer da etapa 1

O consumer deve manter um cursor:

```text
last_event_id
```

Exemplo:

```sql
SELECT id, aggregate_id, event_type, payload
FROM events
WHERE id > $1
ORDER BY id
LIMIT 100;
```

Fluxo:

```text
Consumer
   │
   ├── busca eventos novos
   │
   ├── processa PaymentCreated
   │
   └── atualiza cursor
```

Para o primeiro exercício, o cursor pode ficar em uma tabela:

```sql
CREATE TABLE consumer_offsets (
    consumer_name TEXT PRIMARY KEY,
    last_event_id BIGINT NOT NULL DEFAULT 0
);
```

---

# 9. Exercício: provar a consistência

Faça o publisher criar 100 pagamentos.

Depois desligue o consumer.

Crie mais 100 pagamentos.

Verifique:

```text
payments = 200
events   = 200
```

Depois ligue o consumer novamente.

Ele deve consumir os 200 eventos.

Agora mate o consumer durante o processamento e reinicie.

Observe o que acontece com o evento que estava sendo processado.

Isso leva ao próximo conceito.

---

# 10. At-least-once e idempotência

Um sistema distribuído normalmente deve assumir que um evento pode ser processado mais de uma vez.

Exemplo:

```text
Consumer recebe PaymentCreated
       │
       ▼
processa pagamento
       │
       ▼
processo termina
       │
       X
       │ crash antes de salvar offset
```

Depois do restart:

```text
mesmo evento
    │
    ▼
processado novamente
```

O consumer precisa ser idempotente.

Uma técnica simples:

```sql
CREATE TABLE processed_events (
    consumer_name TEXT NOT NULL,
    event_id BIGINT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (consumer_name, event_id)
);
```

Antes de aplicar o efeito:

```text
BEGIN

INSERT processed_events(...)

se já existir:
    não executar efeito novamente

executar efeito

COMMIT
```

Estude cuidadosamente por que o registro de idempotência e o efeito do evento precisam, quando possível, participar da mesma transação.

---

# 11. Etapa 2 — Sistema escalável

Agora vamos introduzir concorrência.

Arquitetura:

```text
                    PostgreSQL
                  /     |      \
                 /      |       \
              Pub1     Pub2     Pub3
                |        |        |
                +--------+--------+
                         |
                       events
                         |
             +-----------+-----------+
             |           |           |
            C1          C2          C3
```

Teremos vários publishers e vários consumers.

---

# 12. Concorrência nos publishers

Problema:

Duas requisições podem tentar alterar o mesmo pagamento simultaneamente.

Exemplo:

```text
Request A ──┐
            ├── Payment p-1
Request B ──┘
```

Ambas podem ler:

```text
version = 4
```

e tentar criar:

```text
version = 5
```

Isso precisa ser impedido.

Use optimistic concurrency:

```sql
UPDATE payments
SET
    status = $new_status,
    version = version + 1
WHERE id = $id
  AND version = $expected_version;
```

Se nenhuma linha for atualizada, houve conflito de concorrência.

Estude também:

* `SELECT ... FOR UPDATE`;
* locks;
* optimistic locking;
* isolation levels;
* race conditions.

---

# 13. Concorrência nos consumers

Agora imagine três consumers lendo eventos simultaneamente.

Não queremos:

```text
C1 ──> event 10
C2 ──> event 10
C3 ──> event 10
```

se eles pertencem ao mesmo grupo lógico.

Uma abordagem usando PostgreSQL é utilizar:

```sql
SELECT id, aggregate_id, event_type, payload
FROM events
WHERE id > $cursor
ORDER BY id
LIMIT 100
FOR UPDATE SKIP LOCKED;
```

Estude profundamente `FOR UPDATE SKIP LOCKED`.

Ele permite que workers concorrentes adquiram trabalhos diferentes sem ficarem esperando indefinidamente por linhas bloqueadas.

---

# 14. Exercício de concorrência

Execute:

```text
3 publishers
5 consumers
```

Envie milhares de pagamentos.

Verifique:

* nenhum pagamento duplicado;
* nenhum evento perdido;
* eventos com versões consistentes;
* consumidores recuperando eventos após crash;
* ausência de processamento duplicado efetivo.

Crie testes que matem processos aleatoriamente.

O objetivo não é apenas funcionar quando tudo está saudável.

O objetivo é continuar correto durante falhas.

---

# 15. O problema do polling

Agora observe a arquitetura:

```text
Consumer 1 ─┐
Consumer 2 ─┤
Consumer 3 ─┼── polling ──> PostgreSQL
Consumer 4 ─┤
Consumer 5 ─┘
```

Pergunte:

> Quantos consumidores o PostgreSQL consegue sustentar?

> Qual é a frequência de polling?

> O que acontece se houver 100 consumidores?

> O que acontece se houver 100 mil eventos por segundo?

> Como fazer replay?

> Como distribuir eventos entre muitos consumidores?

Essas perguntas motivam o uso de um broker especializado.

---

# 16. Etapa 3 — Introduzir o Outbox

Agora faça uma implementação explicitamente chamada de Outbox.

Tabelas:

```text
payments
outbox
```

Transação:

```sql
BEGIN;

INSERT/UPDATE payments ...;

INSERT INTO outbox (...);

COMMIT;
```

Relay:

```text
PostgreSQL
   │
   │ polling
   ▼
Outbox Relay
   │
   ▼
Broker
```

Neste momento, compare:

```text
Event Log direto
```

com:

```text
State + Outbox + Relay
```

Pergunta principal:

> O que o Outbox está resolvendo que o simples event log já resolve?

---

# 17. Outbox e Event Log não são automaticamente a mesma coisa

Event log:

```text
events
  1
  2
  3
  4
  5
```

é um histórico de eventos.

Outbox:

```text
outbox
  event A -> pending
  event B -> processed
```

é normalmente uma área de publicação confiável entre a transação do domínio e um sistema externo de mensageria.

Uma tabela de outbox pode até ser usada como event log, mas os objetivos arquiteturais não são idênticos.

---

# 18. Etapa 4 — Kafka

Agora introduza Kafka.

Arquitetura:

```text
                  PostgreSQL
                       │
                       ▼
                    Outbox
                       │
                       ▼
                    Relay
                       │
                       ▼
                  ┌────────┐
                  │ Kafka  │
                  └───┬────┘
             ┌────────┼────────┐
             ▼        ▼        ▼
           C1         C2       C3
```

O publisher continua usando a transação do PostgreSQL.

O Kafka entra depois da persistência.

---

# 19. Conceitos Kafka que você deve estudar

## Topic

Um canal lógico de eventos.

Exemplo:

```text
payments.events
```

## Partition

O topic pode ser dividido:

```text
payments.events
├── partition 0
├── partition 1
└── partition 2
```

Isso permite paralelismo.

## Offset

Cada mensagem possui uma posição dentro da partition.

```text
0  1  2  3  4  5  6
            ▲
         consumer
```

## Consumer group

Vários consumers podem compartilhar o trabalho:

```text
Kafka
 ├── partition 0 ──> C1
 ├── partition 1 ──> C2
 └── partition 2 ──> C3
```

Se C2 morrer, Kafka pode redistribuir a partition.

---

# 20. Chave de particionamento para pagamentos

Este é um exercício importante.

Queremos preservar a ordem dos eventos de um mesmo pagamento.

Use algo como:

```text
key = payment_id
```

Então:

```text
Payment p-1
  Created
  Authorized
  Captured
```

deve cair na mesma partition.

Isso ajuda a preservar a ordem relativa dos eventos desse pagamento.

Não confunda isso com ordem global do sistema:

Kafka não fornece uma ordem global entre todas as partitions.

---

# 21. Idempotência continua necessária com Kafka

Não pense:

```text
Kafka = exatamente uma vez
```

como uma regra geral.

Seu sistema deve ser desenhado para tolerar redelivery.

Exemplo:

```text
Kafka
  │
  ▼
Consumer
  │
  ├── executa efeito
  │
  X crash
  │
  └── offset não confirmado
```

Depois:

```text
Consumer
  │
  ▼
mesmo evento novamente
```

Portanto, o efeito do consumer precisa ser idempotente ou ter alguma estratégia equivalente de deduplicação.

---

# 22. Sistema de pagamentos: cuidado com efeitos reais

Um exercício de pagamento deve separar:

```text
Payment Service
```

de:

```text
Payment Processor / PSP
```

Por exemplo:

```text
PaymentCreated
      │
      ▼
Payment Consumer
      │
      ▼
PSP externo
```

Nunca assuma que retry de uma chamada externa é automaticamente seguro.

Para chamadas a um PSP, estude:

* idempotency keys;
* timeouts;
* retries com backoff;
* circuit breaker;
* estados intermediários;
* reconciliação;
* webhooks;
* compensação.

---

# 23. Máquina de estados do pagamento

Uma implementação mais realista pode usar:

```text
CREATED
   │
   ▼
AUTHORIZED
   │
   ▼
CAPTURED
```

Com caminhos de falha:

```text
CREATED
   │
   ├──> FAILED
   │
   └──> AUTHORIZED
           │
           └──> CAPTURED
```

E posteriormente:

```text
CAPTURED
   │
   ▼
REFUNDED
```

O domínio deve rejeitar transições inválidas.

---

# 24. Exercício final de arquitetura

Implemente as três versões.

## Versão A — Simples

```text
1 publisher
1 consumer
PostgreSQL
Event Log
Polling
```

Objetivo:

Entender transações, eventos e offsets.

## Versão B — Escalável sem Kafka

```text
N publishers
N consumers
PostgreSQL
Event Log
SKIP LOCKED
Idempotência
Optimistic locking
```

Objetivo:

Entender concorrência e suas limitações.

## Versão C — Robusta

```text
N publishers
PostgreSQL
Outbox
Relay
Kafka
N consumers
Consumer groups
Partitions
Offsets
Idempotência
```

Objetivo:

Entender uma arquitetura distribuída de produção.

---

# 25. Cenários de falha obrigatórios

Não considere a implementação concluída até testar estes cenários.

## Falha 1 — banco cai antes do commit

Esperado:

```text
payment não existe
ou
transação inteira é revertida
```

## Falha 2 — banco cai depois do commit

Esperado:

```text
payment existe
usuário pode consultar o estado
```

## Falha 3 — consumer cai antes de processar

Esperado:

```text
evento continua disponível
```

## Falha 4 — consumer cai depois do efeito e antes do offset

Esperado:

```text
evento pode ser recebido novamente
efeito não deve duplicar
```

## Falha 5 — dois publishers atualizam o mesmo pagamento

Esperado:

```text
um vence
outro recebe conflito
```

## Falha 6 — dois consumers tentam processar o mesmo trabalho

Esperado:

```text
apenas um adquire o trabalho
```

ou ambos podem receber a mensagem, mas somente um deve produzir o efeito lógico, dependendo do desenho.

## Falha 7 — Kafka indisponível

Com Outbox:

```text
payment = committed
outbox = pending
Kafka = unavailable
```

Quando Kafka voltar:

```text
relay publica evento
```

## Falha 8 — relay publica e cai antes de marcar como processado

Esperado:

```text
evento pode ser publicado novamente
consumer precisa ser idempotente
```

---

# 26. Métricas para acompanhar

Na versão escalável, acompanhe:

* número de eventos pendentes;
* idade do evento mais antigo não processado;
* throughput de publicação;
* throughput de consumo;
* latência entre criação e consumo;
* número de retries;
* número de duplicatas;
* número de conflitos de versão;
* tamanho do event log;
* lag dos consumidores.

No Kafka, acompanhe especialmente:

```text
consumer lag
```

---

# 27. Perguntas que você precisa conseguir responder

Ao terminar o projeto, você deve conseguir explicar sem consultar material:

1. Qual problema o Outbox resolve?
2. Por que não podemos simplesmente fazer `DB commit + publish`?
3. O que significa `at-least-once`?
4. Por que consumidores precisam ser idempotentes?
5. Qual é a diferença entre Event Log e Outbox?
6. Qual é a diferença entre Event Log e Event Sourcing?
7. O que `FOR UPDATE SKIP LOCKED` resolve?
8. O que é optimistic locking?
9. O que é Kafka partition?
10. O que é Kafka offset?
11. O que é consumer group?
12. Como preservar a ordem dos eventos de um pagamento?
13. Por que Kafka não significa automaticamente exactly-once para todo o sistema?
14. Quando PostgreSQL + event log é suficiente?
15. Quando um broker dedicado começa a fazer sentido?
16. Como lidar com falhas entre publicação e confirmação?
17. Como evitar cobrança duplicada em um PSP externo?
18. O que acontece se o mesmo `PaymentCaptured` for recebido duas vezes?
19. Como fazer replay de eventos?
20. Como detectar e corrigir inconsistências entre estado e eventos?

---

# 28. Ordem recomendada de implementação

Não pule diretamente para Kafka.

Siga esta ordem:

```text
1. CRUD de pagamentos
        ↓
2. Transação + Event Log
        ↓
3. Consumer com polling
        ↓
4. Offset persistido
        ↓
5. Idempotência
        ↓
6. Múltiplos publishers
        ↓
7. Concorrência no mesmo pagamento
        ↓
8. Múltiplos consumers
        ↓
9. SKIP LOCKED
        ↓
10. Outbox + Relay
        ↓
11. Testes de falha
        ↓
12. Kafka
        ↓
13. Partitions
        ↓
14. Consumer Groups
        ↓
15. Retries e DLQ
        ↓
16. Observabilidade
```

A intenção é que cada etapa resolva uma limitação encontrada na etapa anterior.

---

# 29. O que você deve aprender com o projeto

O objetivo não é simplesmente criar três aplicações Python.

O objetivo é conseguir enxergar a evolução arquitetural:

```text
                 SIMPLICIDADE
                      │
                      ▼
        PostgreSQL + Event Log
                      │
                      │ escala?
                      ▼
       Concorrência + Idempotência
                      │
                      │ distribuição?
                      ▼
              Outbox + Relay
                      │
                      │ throughput?
                      ▼
                  Kafka
```

Cada camada deve existir porque resolve um problema concreto.

Se você conseguir explicar qual problema cada componente resolve e qual problema novo ele introduz, terá entendido muito mais do que simplesmente saber implementar Kafka.

---

# 30. Projeto final

Construir uma API de pagamentos com:

```text
POST   /payments
GET    /payments/{id}
POST   /payments/{id}/authorize
POST   /payments/{id}/capture
POST   /payments/{id}/refund
```

Eventos:

```text
PaymentCreated
PaymentAuthorized
PaymentCaptured
PaymentFailed
PaymentRefunded
```

Implementar três arquiteturas.

---

## A — Event Log direto

```text
FastAPI → PostgreSQL → Event Log → Consumer
```

Objetivo:

Entender:

* transações;
* event log;
* polling;
* offsets;
* idempotência.

---

## B — Escalável com PostgreSQL

```text
N FastAPI → PostgreSQL → Event Log → N Consumers
```

Com:

* concorrência;
* locks;
* offsets;
* idempotência;
* retries;
* optimistic locking;
* `FOR UPDATE SKIP LOCKED`.

Objetivo:

Entender os limites de utilizar o PostgreSQL diretamente como mecanismo de distribuição de eventos.

---

## C — Kafka

```text
N FastAPI
    │
    ▼
PostgreSQL
    │
    ▼
Outbox
    │
    ▼
Relay
    │
    ▼
Kafka
    │
    ├── Payment Consumer
    ├── Fraud Consumer
    ├── Notification Consumer
    └── Analytics Consumer
```

Com:

* partitions;
* consumer groups;
* offsets;
* retries;
* DLQ;
* idempotência;
* observabilidade;
* testes de falha.

---

# 31. Comparação final

Ao final do projeto, monte uma tabela semelhante a esta:

| Característica             | Event Log PostgreSQL  | Outbox + Broker             | Kafka                 |
| -------------------------- | --------------------- | --------------------------- | --------------------- |
| Complexidade               | baixa                 | média                       | alta                  |
| Infraestrutura             | PostgreSQL            | PostgreSQL + broker + relay | PostgreSQL + Kafka    |
| Polling                    | sim                   | normalmente no relay        | não para consumidores |
| Escalabilidade             | limitada              | alta                        | muito alta            |
| Replay                     | possível              | depende do broker           | excelente             |
| Consumer groups            | implementação própria | broker                      | nativo                |
| Particionamento            | implementação própria | broker                      | nativo                |
| Ordering                   | implementação própria | broker                      | por partition         |
| Retenção                   | implementação própria | broker                      | nativa                |
| Operação                   | simples               | média                       | mais complexa         |
| Bom para sistemas pequenos | sim                   | talvez                      | geralmente não        |
| Bom para alto throughput   | limitado              | sim                         | sim                   |

Não trate essa tabela como uma regra absoluta.

O objetivo é entender os trade-offs.

---

# 32. Desafio final

Depois de implementar as três arquiteturas, escreva uma resposta para:

> Se eu estivesse construindo um sistema real de pagamentos hoje, qual arquitetura escolheria e por quê?

Considere:

* volume;
* consistência;
* disponibilidade;
* complexidade operacional;
* custo;
* observabilidade;
* requisitos de replay;
* requisitos de auditoria;
* número de consumidores;
* taxa de eventos;
* necessidade de integração com sistemas externos;
* tolerância a duplicidade;
* requisitos de ordenação;
* estratégia de recuperação de falhas.

A resposta ideal não deve ser simplesmente:

```text
Kafka é melhor.
```

ou:

```text
PostgreSQL é mais simples.
```

Ela deve explicar **qual problema cada arquitetura resolve e em qual escala ela deixa de ser adequada**.

---

# 33. Resultado esperado

Ao terminar este projeto, você deverá conseguir visualizar três arquiteturas:

## Arquitetura 1

```text
                 PostgreSQL
                /          \
           payments       events
                            │
                            ▼
                         Consumer
```

## Arquitetura 2

```text
              ┌───────────────┐
              │  PostgreSQL   │
              ├───────────────┤
              │ payments      │
              │ events        │
              └───────┬───────┘
                      │
            ┌─────────┼─────────┐
            ▼         ▼         ▼
           C1        C2        C3
```

## Arquitetura 3

```text
                 PostgreSQL
                     │
                     ▼
                  Outbox
                     │
                     ▼
                   Relay
                     │
                     ▼
              ┌─────────────┐
              │    Kafka    │
              └──────┬──────┘
                     │
          ┌──────────┼──────────┐
          ▼          ▼          ▼
       Payment     Fraud     Notification
       Consumer   Consumer     Consumer
```

O ponto principal do estudo é entender **por que evoluímos de uma arquitetura para outra**.

Não introduza Kafka porque "sistemas modernos usam Kafka".

Introduza Kafka quando os requisitos do sistema justificarem a complexidade adicional.
