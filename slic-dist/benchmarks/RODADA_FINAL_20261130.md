# Rodada final de benchmark — 30/11/2026

Esta rodada preservou os resultados anteriores e usou as mesmas três dimensões e parâmetros SLIC da rodada validada anterior, ampliando para dez repetições após um aquecimento.

```powershell
python benchmarks/benchmark.py --sizes 128x128 256x256 512x512 --participants 1 2 3 --k 100 --m 10 --iter 5 --warmups 1 --repeats 10 --output-dir benchmarks/results
```

O ambiente foi Windows 11, Python 3.13.14, CPU AMD64 com 8 processadores lógicos; os nós gRPC foram processos locais em loopback. As imagens sintéticas usaram sementes 20261130, 20261131 e 20261132. A inicialização do cluster ficou fora da medição distribuída; o tempo de parede distribuído incluiu probes de status, transferência, RPC e processamento. O tempo local incluiu RGB→Lab e SLIC.

Cada modalidade local e cada cenário distribuído teve dez amostras. Os nove cenários distribuídos concluíram com o número solicitado de participantes; ARI médio e mínimo foram 1,0 em todas as combinações. A tabela registra média, mediana, desvio-padrão amostral, mínimo, máximo, speedup e eficiência. Speedup é média local / média distribuída; eficiência é speedup / participantes efetivos.

| Imagem | Modalidade | Nós | Média (s) | Mediana (s) | Desvio-padrão (s) | Mínimo (s) | Máximo (s) | Speedup | Eficiência |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 128×128 | Local | — | 0,1830 | 0,1861 | 0,0092 | 0,1668 | 0,1932 | 1,000 | — |
| 128×128 | Distribuído | 1 | 0,2605 | 0,2608 | 0,0101 | 0,2435 | 0,2811 | 0,702 | 70,2% |
| 128×128 | Distribuído | 2 | 0,3080 | 0,3068 | 0,0040 | 0,3025 | 0,3157 | 0,594 | 29,7% |
| 128×128 | Distribuído | 3 | 0,3550 | 0,3500 | 0,0129 | 0,3433 | 0,3871 | 0,515 | 17,2% |
| 256×256 | Local | — | 0,6439 | 0,6272 | 0,0314 | 0,6059 | 0,7057 | 1,000 | — |
| 256×256 | Distribuído | 1 | 0,7442 | 0,7017 | 0,1143 | 0,6802 | 1,0590 | 0,865 | 86,5% |
| 256×256 | Distribuído | 2 | 0,7846 | 0,7769 | 0,0271 | 0,7559 | 0,8476 | 0,821 | 41,0% |
| 256×256 | Distribuído | 3 | 0,7961 | 0,7905 | 0,0288 | 0,7669 | 0,8470 | 0,809 | 27,0% |
| 512×512 | Local | — | 3,4035 | 3,4038 | 0,1027 | 3,2460 | 3,6176 | 1,000 | — |
| 512×512 | Distribuído | 1 | 3,5562 | 3,5167 | 0,1005 | 3,4470 | 3,7101 | 0,957 | 95,7% |
| 512×512 | Distribuído | 2 | 3,4967 | 3,5023 | 0,0732 | 3,3827 | 3,6010 | 0,973 | 48,7% |
| 512×512 | Distribuído | 3 | 3,6053 | 3,6201 | 0,0698 | 3,4825 | 3,7097 | 0,944 | 31,5% |

Nenhum cenário distribuído superou o tempo local nesta execução. Esse resultado descreve apenas esta máquina e a execução em loopback; não demonstra desempenho entre computadores.

Artefatos, todos com dez amostras por cenário:

- [CSV](results/benchmark_20261130T181109Z_220294ae.csv)
- [JSON com amostras, sementes, parâmetros, ARI e participantes](results/benchmark_20261130T181109Z_220294ae.json)
- [Gráfico de tempos](results/benchmark_20261130T181109Z_220294ae_tempo.png)
- [Gráfico de speedup](results/benchmark_20261130T181109Z_220294ae_speedup.png)
- [Gráfico de eficiência](results/benchmark_20261130T181109Z_220294ae_eficiencia.png)
- [Gráfico por dimensão](results/benchmark_20261130T181109Z_220294ae_tamanhos.png)

Os arquivos da rodada anterior `benchmark_20261130T172346Z_cff788c0` continuam preservados.
