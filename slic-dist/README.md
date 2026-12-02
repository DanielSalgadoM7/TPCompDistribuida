# SLIC Distribuído

Implementação acadêmica de segmentação de imagens com SLIC e distribuição do processamento entre processos Python que se comunicam por gRPC. O projeto atende ao contexto da disciplina de Computação Distribuída da PUC Minas, curso de Engenharia de Computação, conforme o enunciado fornecido ao grupo. Este README descreve o código atual; os resultados de execução e benchmark estão registrados nos READMEs de testes e benchmark.

O README da raiz é apenas um índice. Esta é a documentação técnica principal. [`docs/RELATORIO_TECNICO.md`](../docs/RELATORIO_TECNICO.md) preserva o retrato da auditoria estática de 31/10/2026, anterior às alterações descritas nesta rodada.

## Objetivo e motivação

Segmentação de imagens divide uma imagem em regiões coerentes. SLIC produz superpixels: grupos compactos de pixels vizinhos, úteis como unidades menores para análise e processamento posterior. O trabalho distribui atribuições de pixels e somas parciais entre nós para exercitar RPC, paralelismo, eleição e ordenação lógica de eventos.

A divisão por faixas permite processar regiões diferentes em paralelo. O algoritmo ainda precisa de centros globais e de agregação por iteração; por isso, o líder calcula os novos centros antes de iniciar a iteração seguinte. O sistema não replica estado e não deve ser interpretado como serviço tolerante a qualquer falha.

## Fundamentação técnica

### Segmentação e SLIC

Segmentação associa um rótulo a cada pixel para formar regiões. Superpixels reduzem a quantidade de elementos sem abandonar totalmente a forma dos objetos. SLIC (Simple Linear Iterative Clustering) adapta uma ideia de agrupamento por cor e posição espacial a uma grade de centros iniciais.

O código converte a imagem RGB para CIELAB com `skimage.color.rgb2lab`. Para cada centro $c=(L_c,a_c,b_c,x_c,y_c)$, `slic_core.assign` calcula a distância quadrática:

$$
D^2(p,c) = (L-L_c)^2 + (a-a_c)^2 + (b-b_c)^2
           + \left(\frac{m}{S}\right)^2\left((x-x_c)^2+(y-y_c)^2\right)
$$

Aqui $p=(L,a,b,x,y)$ é o pixel, $m$ é a compactness, e $S$ é o espaçamento aproximado entre centros. A implementação compara $D^2$, sem calcular a raiz quadrada; isso preserva a ordem das distâncias não negativas. A busca de cada centro fica limitada à janela de coordenadas de até $S$ pixels em cada direção, recortada aos limites da imagem.

`slic_core.init_centers` estima $S=max(floor(sqrt(HW/k)),1)$ e coloca centros em grade nas posições `s // 2`, espaçadas por `s`. Por isso, o número efetivo de centros pode diferir do `k` pedido. Em cada iteração, `assign` atribui pixels aos centros mais próximos e `accumulate` soma $L,a,b,x,y$ e a quantidade de pixels por centro. O coordenador soma as parciais e `update_centers` calcula as médias; centros sem pixels mantêm a posição anterior. A iteração termina após `max_iter` ou quando o deslocamento médio espacial fica abaixo de `0.1` pixel.

Ao final, `enforce_connectivity` preenche pixels sem rótulo pelo rótulo vizinho mais próximo, identifica componentes conexos com conectividade 4 e funde componentes pequenos, com limiar `(S*S)//4`. Esse pós-processamento é realizado pelo líder sobre o mapa já agregado.

### SLIC distribuído e consistência das faixas

O líder converte a imagem completa para Lab e separa linhas contíguas entre os nós que responderam ao heartbeat. As linhas são divididas em intervalos semiabertos `[row_start, row_end)`. Cada worker recebe sua faixa, mas os centros mantêm coordenadas globais. `assign` considera centros cujas janelas espaciais alcançam cada pixel da faixa; não é necessária uma cópia de halo para essa implementação porque as atribuições são por pixel, seguidas de uma redução global.

Em cada iteração, o líder envia os centros, recebe somas e contagens por faixa, agrega cada partição uma vez e atualiza os centros. Depois recolhe os rótulos, ordena as faixas por linha inicial e verifica que cobrem a imagem sem lacunas ou sobreposição. A conectividade é aplicada depois da concatenação, portanto componentes que cruzam uma fronteira de faixa podem ser unidos no mapa global.

### Computação distribuída

Um sistema distribuído executa componentes em processos que podem estar em máquinas distintas e coordena seu trabalho por mensagens. Aqui, o cliente submete a imagem ao líder; o líder divide e agenda faixas; os workers calculam parciais; e o líder agrega as respostas. `ThreadPoolExecutor` executa chamadas de faixas em paralelo no processo coordenador. A comunicação é entre processos mesmo quando todos usam `127.0.0.1` na configuração de demonstração.

### gRPC e Protocol Buffers

RPC permite invocar uma operação remota através de uma interface. Protocol Buffers definem os tipos e a serialização binária dessas mensagens. O serviço `Node` está em [`proto/slic.proto`](proto/slic.proto); os stubs Python usados em tempo de execução são gerados em `node/slic_pb2.py` e `node/slic_pb2_grpc.py`.

| RPC | Uso no projeto |
|---|---|
| `SubmitImage(ImageRequest) → ImageResult` | Cliente envia imagem e parâmetros, com ID idempotente; resposta inclui estado, líder, época e participantes. |
| `LoadStrip(Strip) → Ack` | Líder carrega Lab e limites de uma faixa no worker. |
| `RunIteration(Centers) → PartialSums` | Worker atribui pixels e retorna somas e contagens da iteração. |
| `GetLabels(JobRef) → LabelStrip` | Líder coleta rótulos e limites da partição. |
| `Election(ElectionMsg) → ElectionAnswer` | Nó participa da eleição Bully respondendo que está ativo. |
| `Coordinator(CoordinatorMsg) → Ack` | Anúncio do novo líder. |
| `Heartbeat(Ping) → Ack` | Verificação de liveness. |
| `Status(StatusRequest) → NodeStatus` | Consulta prontidão, líder, época e jobs ativos. |

As chamadas são unary (uma requisição e uma resposta). Timeouts, intervalos de heartbeat, tentativas e limites de concorrência ficam em `config.yaml`.

### Bully e heartbeat

Cada nó tem um ID inteiro positivo definido em `config.yaml`. Após atraso de inicialização, o nó consulta por RPC os demais nós. Se nenhum nó de ID maior responder, anuncia-se líder; se algum responder, aguarda o anúncio de coordenador e reinicia a eleição se ele não chegar. O nó que recebe pedido de eleição de ID menor participa da eleição se ainda não conhece um líder válido.

Cada nó que não é líder verifica o líder conhecido por heartbeat; duas falhas seguidas iniciam eleição. Cada campanha e tarefa tem um termo de liderança monotônico. O maior termo observado é persistido localmente em arquivo JSON via substituição atômica, e mensagens de tarefas com termo antigo são recusadas. Essa persistência é local, não replicada. O Bully não fornece quorum nem consenso: uma partição de rede ainda pode criar visões diferentes de liderança.

### Relógios lógicos de Lamport

Relógios físicos de computadores diferentes podem divergir. Lamport fornece uma ordem lógica compatível com causalidade: um evento local ou envio chama `tick`/`send` e incrementa o contador; ao receber timestamp (t_m), `receive` atualiza para `max(t_local, t_m) + 1`. `LamportClock` protege o contador com `threading.Lock`.

O timestamp ordena eventos causalmente relacionados, mas timestamps iguais em processos diferentes não dão uma ordem total sozinhos. Os logs registram timestamp e ID de nó, além de campos opcionais de tipo, job, mensagem e iteração; ordenar por timestamp e depois nó cria uma apresentação determinística dos registros, não uma nova garantia de causalidade. Em `RunIteration`, Lamport ajuda a rejeitar pedidos antigos, enquanto job/partição/iteração e cache de resultados fazem o controle de duplicidade. O timestamp não é usado como identidade da tarefa.

### Falhas e idempotência

O coordenador classifica erros gRPC. `UNAVAILABLE`, `DEADLINE_EXCEEDED` e `RESOURCE_EXHAUSTED` recebem tentativas limitadas com backoff exponencial e jitter; `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `INTERNAL` e inconsistências são reportados sem retry genérico. O worker indisponível entra em quarentena temporária. A descoberta é atualizada a cada tentativa, então nós que reiniciam podem voltar a participar.

Para um worker substituto, o coordenador recarrega a faixa e repete a iteração necessária. As tarefas carregam job, partição, operação, iteração e termo. Resultados parciais são agregados uma vez por partição; antes de responder, o líder confere metadados, cobertura das linhas, dimensões e índices de rótulos. O worker serializa operações do mesmo job com lock e reutiliza respostas idempotentes. O cliente envia um ID de requisição; o líder coalesce duplicatas simultâneas e armazena resultados concluídos num cache limitado por quantidade, tempo e bytes. Reutilizar o ID com payload diferente é recusado. Esses caches são voláteis e não sobrevivem a reinicialização.

Se o líder cai durante um job, a nova época impede que mensagens antigas sejam aceitas. Como não há checkpoint nem estado replicado, o job antigo não é continuado. O cliente descobre o novo líder e pode reenviar a imagem com o mesmo ID; uma resposta marcada `JOB_RESTARTED` informa explicitamente que o cálculo começou do início. Falha de recuperação, ausência de workers ou erro não transitório terminam com estado e mensagem explícitos. Não há RPC dedicada para cancelar um job: timeout ou Ctrl+C encerram a espera local, mas não garantem que a computação remota pare. O gRPC também não interrompe necessariamente um cálculo que ultrapassou deadline; o worker lento pode ainda consumir CPU enquanto o substituto repete a faixa.

## Arquitetura e fluxo de mensagens

```mermaid
flowchart LR
    C[Cliente] -->|SubmitImage| L[Líder eleito]
    L -->|Heartbeat / eleição| N[Demais nós]
    L -->|LoadStrip| W1[Workers]
    L -->|RunIteration: centros| W1
    W1 -->|PartialSums| L
    L -->|Agrega e atualiza centros| L
    L -->|GetLabels| W1
    W1 -->|LabelStrip| L
    L -->|ImageResult| C
```

Os workers são os nós da configuração que respondem ao heartbeat, incluindo o próprio líder por meio do seu stub local. Os contratos de mensagem são os definidos no `.proto`; não há streaming RPC.

## Estrutura do projeto

```text
TPCompDistribuida/
├── README.md                     # índice para esta documentação
├── docs/RELATORIO_TECNICO.md     # retrato da auditoria estática histórica
└── slic-dist/
    ├── client.py                 # valida imagem, envia RPC e grava visualização
    ├── config.yaml               # IDs, hosts e portas dos nós
    ├── requirements.txt          # versões das dependências
    ├── proto/slic.proto          # contratos gRPC
    ├── node/server.py            # servidor e estado dos workers
    ├── node/coordinator.py       # líder, distribuição e agregação
    ├── node/election.py          # Bully e heartbeat
    ├── node/lamport.py           # relógio lógico e logger CSV
    ├── node/slic_core.py         # núcleo SLIC e slic_local de referência
    ├── node/slic_pb2.py          # mensagens Protobuf geradas
    ├── node/slic_pb2_grpc.py     # stubs/handlers gRPC gerados
    ├── test_stale.py             # utilitário manual para mensagens antigas
    ├── tests/                    # testes unitários e de integração com processos
    ├── benchmarks/                # métricas, execução reproduzível e gráficos
    └── scripts/check_cluster.py  # consulta status dos nós configurados
    ├── foto.jpg                  # imagem de entrada incluída
    └── logs/                     # arquivos de log por nó
```

`resultado.png` é um artefato de saída presente no repositório, não um módulo do sistema.

## Requisitos e instalação

As versões de execução estão fixadas em `requirements.txt`. Python 3.10 ou superior compatível com essas versões é recomendado. Dependências para testes e gráficos estão em `requirements-dev.txt`.

### Windows PowerShell

```powershell
cd slic-dist
py -3.10 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m pip install -r requirements-dev.txt
python -m grpc_tools.protoc -I proto --python_out=node --grpc_python_out=node proto/slic.proto
```

### Linux/macOS

```bash
cd slic-dist
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m pip install -r requirements-dev.txt
python -m grpc_tools.protoc -I proto --python_out=node --grpc_python_out=node proto/slic.proto
```

Os arquivos gerados já estão no repositório; o comando `protoc` é necessário quando o schema for alterado ou os stubs precisarem ser regenerados. Execute-o dentro de `slic-dist`. Não edite manualmente `slic_pb2*.py`.

## Configuração para vários nós

Todos os processos devem conhecer a mesma lista de IDs, hosts alcançáveis e portas. No modo local, o arquivo incluído configura três processos na mesma máquina:

```yaml
nodes:
  - {id: 1, host: 127.0.0.1, port: 50051}
  - {id: 2, host: 127.0.0.1, port: 50052}
  - {id: 3, host: 127.0.0.1, port: 50053}
```

Em computadores distintos, substitua cada host pelo endereço IP ou nome DNS anunciado pela máquina daquele ID, mantendo o mesmo arquivo topológico em todos os nós e no cliente. Libere TCP de entrada nas portas configuradas e conectividade entre os nós; permita também que o cliente alcance pelo menos os nós candidatos ao líder. O servidor escuta nas interfaces (`[::]`), mas os canais gRPC usam transporte sem TLS e sem autenticação. Use somente rede confiável. O parsing atual de `host:port` não documenta suporte a hosts IPv6 literais.

## Execução

Abra um terminal por nó, sempre com diretório atual `slic-dist`:

```powershell
python node/server.py --id 1
python node/server.py --id 2
python node/server.py --id 3
```

`server.py` aceita `--id` (obrigatório) e `--config` (padrão `config.yaml`). O processo aguarda a eleição inicial; o maior ID acessível tende a vencer Bully. Consulte a prontidão, líder e termo com `python scripts/check_cluster.py --config config.yaml`. Depois, no mesmo diretório, submeta uma imagem:

```powershell
python client.py foto.jpg --k 800 --out resultado.png
```

Argumentos do cliente: `image` (caminho obrigatório), `--k` (superpixels desejados, padrão 500), `--m` (compactness, padrão 10), `--iter` (iterações máximas, padrão 10) e `--out` (saída, padrão `resultado.png`). O cliente converte a imagem para três canais RGB de 8 bits, tenta nós por ID decrescente e segue `leader_id` quando outro nó informa o líder. O resultado é salvo como imagem com os limites dos superpixels.

O timeout padrão do cliente é 180 segundos para descoberta, submissão e nova tentativa. Excedê-lo não garante que o cálculo já iniciado no líder seja cancelado. Pode-se fornecer `--timeout` e `--request-id`.

## Logs e ferramenta de mensagens antigas

Cada nó grava `logs/node_<id>.log`, relativo ao diretório de execução. Na inicialização, o arquivo daquele ID é zerado. As linhas são CSV: horário UTC, contador Lamport, ID do nó, tipo de evento, job, mensagem, iteração, termo e descrição. Campos indisponíveis ficam vazios. Os eventos do job registram início, faixas carregadas, retries e conclusão.

PowerShell, para ordenar os registros por relógio e desempatar pelo ID do nó:

```powershell
$logs = Get-Content .\logs\node_*.log | ConvertFrom-Csv -Header utc,lamport,node,type,job,message,iteration,term,event
$logs | Sort-Object @{Expression={[long]$_.lamport}}, @{Expression={[int]$_.node}} | Format-Table
```

Bash:

```bash
cat logs/node_*.log | sort -t, -k2,2n -k3,3n
```

`test_stale.py` é um utilitário manual para enviar iterações com timestamps antigos. Ele espera um nó acessível no primeiro item de `config.yaml`. Não o execute contra um job de produção; sua finalidade é exercitar os handlers de descarte e cache.

## Situação dos mecanismos e limitações

| Mecanismo | Situação no código atual |
|---|---|
| RPC cliente/líder/worker | Implementado com gRPC unary e mensagens Protobuf; há testes de integração com processos reais. |
| SLIC distribuído | Particionamento, cálculo de parciais, agregação, validações e conectividade implementados; o benchmark compara a segmentação com `slic_local` via ARI. |
| Paralelismo | Chamadas por partição executadas em `ThreadPoolExecutor`. |
| Bully/heartbeat | Implementados com timeouts, detecção por falhas consecutivas e termos persistidos localmente; sem quorum ou consenso formal. |
| Lamport | `tick`, `send`, `receive` e log timestamped implementados; timestamps não são IDs de tarefa. |
| Idempotência | Cache limitado de requisições do cliente e cache de worker por job/partição/iteração; volátil. |
| Falha de worker | Erros transitórios são limitados e tentam workers redescobertos; sem alternativa, o job termina explicitamente. |
| Falha do líder | Nova época rejeita mensagens antigas; cliente reenvia a imagem e reinicia o job sem checkpoint, identificado no resultado. |
| Desempenho | Benchmark reproduzível compara SLIC local e RPC distribuído e exporta CSV, JSON e gráficos. |
| Réplicas/2PC | Não implementados. |
| Segurança | Sem TLS ou autenticação; rede confiável necessária. |

O worker guarda a faixa Lab, rótulos e resposta da iteração mais recente durante um job. O cache de requisições limita entradas, TTL e bytes de resposta; os jobs de worker têm TTL e quantidade configurados. Isso não equivale a armazenamento durável nem limita todos os buffers temporários por bytes. Uma operação que excede timeout pode continuar executando no worker original.

## Trabalhos futuros e entregas acadêmicas

Para a primeira entrega, o relatório do artigo deve explicar o problema, arquitetura, payloads RPC, Bully, Lamport, desafios e contribuição individual, com evidências de execução realmente coletadas pelo grupo.

Para executar os testes e benchmark, consulte [`tests/README.md`](tests/README.md) e [`benchmarks/README.md`](benchmarks/README.md). Os resultados exportados são específicos da máquina e devem ser analisados antes de afirmar ganho de desempenho. O sistema não implementa réplicas, Two-Phase Commit, checkpoint de jobs, TLS ou autenticação. O relatório histórico de auditoria documenta o estado anterior; estes READMEs descrevem a implementação e validação atuais. Nenhum deles substitui o artigo da disciplina.

## Validação entre computadores Windows

O roteiro detalhado para validar dois computadores na mesma rede está em [NETWORK_TEST.md](NETWORK_TEST.md). A configuração usa IPs alcançáveis, listener IPv4 `0.0.0.0` e regras de entrada no Firewall do Windows. A execução física em duas máquinas ainda depende do grupo.
