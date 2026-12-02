# Benchmark local versus distribuído

`benchmark.py` compara a referência `slic_local()` com a execução gRPC. A imagem e os parâmetros são iguais em cada par. Por padrão, gera três imagens determinísticas (128×128, 256×256 e 512×512), usa os cenários distribuídos com 1, 2 e 3 nós, faz um aquecimento e três repetições por cenário.

## Executar em loopback

Na pasta `slic-dist`:

```powershell
python benchmarks/benchmark.py
```

Para uma rodada menor:

```powershell
python benchmarks/benchmark.py --sizes 64x64 128x128 192x192 --participants 1 2 3 --k 36 --iter 4 --warmups 1 --repeats 2
```

Para uma imagem real:

```powershell
python benchmarks/benchmark.py --image foto.jpg --participants 1 2 3 --k 500 --iter 10 --warmups 1 --repeats 3
```

`--participants` escolhe quantos dos IDs iniciais da configuração serão iniciados para o cenário. O resultado informa os IDs que efetivamente processaram faixas: o líder pode participar como worker, e imagens com menos linhas do que nós usam no máximo um participante por faixa. A execução local dos processos mede o custo de RPC e serialização em loopback, sem contar a inicialização dos servidores. O tempo distribuído de parede inclui probes de status, envio/recebimento gRPC e processamento; `server_mean_seconds` separa o tempo relatado pelo líder. O SLIC local mede conversão RGB→Lab e segmentação.

## Cluster entre máquinas

Edite `config.yaml` com os endereços alcançáveis dos nós e inicie cada processo em sua máquina:

```powershell
python node/server.py --id 1 --config config.yaml
```

Depois, no cliente do benchmark, execute:

```powershell
python benchmarks/benchmark.py --external-cluster --config config.yaml --participants 3 --image foto.jpg --repeats 3
```

No modo externo, os serviços já devem estar ativos e acessíveis; o benchmark não inicia nem encerra processos. Configure o firewall para permitir TCP nas portas gRPC entre os nós e do cliente até os nós da configuração. O transporte atual não usa TLS/autenticação, então use somente rede confiável. Não foi validada uma execução em máquinas distintas até que uma seja efetivamente feita nesse ambiente.

## Métricas e arquivos

Por padrão, os artefatos são gravados em `benchmarks/results/`. Cada execução cria nomes únicos e não substitui artefatos anteriores:

- CSV com resumo por imagem e modalidade, tempos individuais em JSON, estatísticas, participantes, ARI, speedup e eficiência.
- JSON com parâmetros, sementes, plataforma, Python e amostras por cenário.
- Gráficos PNG de tempo, speedup, eficiência e tempo por tamanho de imagem.

Use `--output-dir pasta` para escolher outra pasta. `--seed` muda a semente das imagens sintéticas; `--sizes`, `--participants`, `--k`, `--m`, `--iter`, `--warmups` e `--repeats` ajustam os cenários. Para calcular speedup, use a média local dividida pelo tempo médio distribuído. A eficiência é speedup dividido pelo número médio real de participantes, em porcentagem. Resultado menor que 100% significa overhead/custo serial; valores acima de 100% não devem ser interpretados como escalabilidade física sem analisar variância e ambiente.

ARI (Adjusted Rand Index) compara a segmentação distribuída com o resultado local sem exigir que os números dos rótulos coincidam. ARI próximo de 1 indica partições semelhantes. Os gráficos e estatísticas são gerados apenas a partir das execuções concluídas; cenários falhos são marcados no CSV/JSON.

## Reprodução dos resultados registrados

Rodada validada em 2026-11-30, Windows 11, Python 3.13.14, CPU AMD64 (8 processadores lógicos), processos gRPC em loopback. Comando:

```powershell
python benchmarks/benchmark.py --sizes 128x128 256x256 512x512 --participants 1 2 3 --k 100 --iter 5 --warmups 1 --repeats 2 --output-dir benchmarks/results
```

As sementes foram 20261130, 20261131 e 20261132. A inicialização dos servidores ficou fora da medição; o tempo distribuído de parede incluiu descoberta/status, transferência e RPC. Os tempos são médias de duas repetições após um aquecimento. Os três participantes solicitados realmente participaram em cada cenário com três nós. ARI foi 1,0 em todas as repetições.

| Imagem | Modalidade | Participantes efetivos | Tempo médio (s) | Speedup | Eficiência |
|---|---|---:|---:|---:|---:|
| 128×128 | Local | — | 0,1666 | 1,000 | — |
| 128×128 | Distribuído | 1 | 0,2393 | 0,696 | 69,6% |
| 128×128 | Distribuído | 2 | 0,2847 | 0,585 | 29,3% |
| 128×128 | Distribuído | 3 | 0,3513 | 0,474 | 15,8% |
| 256×256 | Local | — | 0,5905 | 1,000 | — |
| 256×256 | Distribuído | 1 | 0,6926 | 0,853 | 85,3% |
| 256×256 | Distribuído | 2 | 0,7163 | 0,824 | 41,2% |
| 256×256 | Distribuído | 3 | 0,7910 | 0,747 | 24,9% |
| 512×512 | Local | — | 3,1789 | 1,000 | — |
| 512×512 | Distribuído | 1 | 3,4052 | 0,934 | 93,4% |
| 512×512 | Distribuído | 2 | 3,4679 | 0,917 | 45,8% |
| 512×512 | Distribuído | 3 | 3,3698 | 0,943 | 31,4% |

Nesta máquina e com este algoritmo, nenhum cenário distribuído foi mais rápido que o local. A carga cresce em três processos, mas RGB/Lab, coordenação, RPC e agregação adicionam custo; com duas repetições e uma única máquina, diferenças pequenas também sofrem ruído de escalonamento. Esses números não permitem afirmar ganho entre máquinas diferentes. O resultado completo, incluindo tempos individuais, desvio-padrão, IDs participantes, ambiente e ARI, está em [`benchmark_20261130T172346Z_cff788c0.csv`](results/benchmark_20261130T172346Z_cff788c0.csv) e [`benchmark_20261130T172346Z_cff788c0.json`](results/benchmark_20261130T172346Z_cff788c0.json). Os quatro PNGs com prefixo `benchmark_20261130T172346Z_cff788c0_` contêm os gráficos.

Uma execução exploratória anterior está preservada sob o prefixo `benchmark_20261130T172049Z_05e772c1`; ela contém cenários falhos que motivaram correções de eleição e integridade. Use os resultados da tabela e o prefixo `cff788c0` para a rodada validada.

## Rodada mais recente de benchmark

A rodada de 30/11/2026 com dez repetições está documentada em [RODADA_FINAL_20261130.md](RODADA_FINAL_20261130.md). Os CSVs, JSONs e gráficos novos foram acrescentados sem substituir os arquivos da rodada anterior.
