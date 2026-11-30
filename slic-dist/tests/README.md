# Testes do SLIC distribuído

Os testes unitários cobrem Lamport, termos de liderança, classificação de erros e backoff, idempotência, núcleo SLIC e métricas. Os testes de integração iniciam processos Python independentes em portas livres e comunicam-se por gRPC. A fixture cria arquivos temporários próprios, espera a eleição inicial e encerra os processos ao final.

## Instalação

Na pasta `slic-dist`, instale dependências de execução e desenvolvimento:

```powershell
python -m pip install -r requirements.txt
python -m pip install -r requirements-dev.txt
```

## Comandos

```powershell
# Todos os testes
python -m pytest -q

# Unitários
python -m pytest tests/unit -q

# Processos reais, eleição, distribuição e falhas
python -m pytest tests/integration -q

# Cobertura do código de produção
python -m pytest --cov-config=.coveragerc --cov=node --cov=client --cov-branch --cov-report=term-missing --cov-report=html
```

O relatório HTML é criado em `htmlcov/`. Para manter resultados de testes fora do repositório no PowerShell, use um diretório temporário exclusivo:

```powershell
$testTemp = Join-Path $env:TEMP 'slic-pytest-temp'
python -m pytest -q --basetemp $testTemp
```

Os cenários de integração de falha usam dois hooks controlados. `fail_once` retorna um erro gRPC determinístico; `crash_once` encerra o processo worker com código 86 na entrada de `LoadStrip`, `RunIteration` ou `GetLabels`, simulando perda do processo durante a chamada. O harness só ativa esses hooks nos processos de teste pela variável `SLIC_ENABLE_TEST_HOOKS=1`; o servidor normal não os ativa por padrão. Os testes verificam recuperação em outro worker, ausência de worker utilizável, retorno de worker após reinicialização, queda do líder durante job e retorno explícito de job reiniciado desde a imagem.

Os erros injetados tornam a recuperação repetível, mas não substituem uma medição de falhas físicas de rede ou de máquina. A suíte não prova comportamento durante partições de rede nem oferece consenso/quorum.

## Evidência desta implementação

Na rodada final de validação, com Python 3.13.14 no Windows 11:

| Comando | Resultado observado |
|---|---|
| `python -m pytest --cov=node --cov=client --cov-report=term-missing --cov-report=html -q --basetemp $env:TEMP\codex-slic-pytest-final4` | 45 testes aprovados em 113,89 s; cobertura total de 48%. |
| `python -m pytest tests/unit -q` | 33 testes unitários aprovados em 0,49 s. |
| Integrações na suíte completa | 12 cenários aprovados, incluindo jobs simultâneos, erros RPC e encerramento real do worker nos três RPCs, retorno do worker e queda do líder. |

Cobertura por módulos críticos nesta execução: `coordinator.py` 65%, `election.py` 43%, `worker_pool.py` 96%, `runtime_config.py` 93%, `failures.py` 100% e `slic_core.py` 86%. O total inclui stubs Protobuf gerados e não instrumenta subprocessos iniciados pelos testes; por isso `server.py` aparece com 0% nessa medição, embora seus handlers sejam exercitados nos testes de integração reais. A porcentagem é uma medida do processo pytest, não uma alegação de que o servidor não foi testado. O HTML está em `htmlcov/`.

Também foi feita uma execução normal do `client.py` com dois processos gRPC: recebeu `JOB_COMPLETED`, processou `foto.jpg` e gravou um PNG de saída de 486.411 bytes em diretório temporário. O benchmark e os seus dados estão descritos em [`../benchmarks/README.md`](../benchmarks/README.md).

## Validação final com cobertura de subprocessos

Em 30/11/2026, com Python 3.13.14 no Windows 11 e pytest-cov 7.1.0/coverage.py 7.18.0, a suíte completa aprovou 46 testes em 33,04 s. A cobertura global foi 65%; `server.py` atingiu 57%, agora com linhas executadas em processos de servidor reais iniciados pelos testes. Cobertura dos módulos centrais: `coordinator.py` 65%, `election.py` 59%, `job_state.py` 77%, `runtime_config.py` 94%, `slic_core.py` 88%, `worker_pool.py` 96%, `failures.py` 100% e `lamport.py` 100%. O relatório HTML foi gerado em `htmlcov/`.

A cobertura dos 12 testes de integração isolados também passou e registrou 57% em `server.py`. O harness encerra normalmente os servidores para gravar os dados de cobertura; os testes de crash continuam encerrando os workers com código 86. `.coveragerc` usa os patches de subprocesso e `_exit` do coverage.py. Permanecem caminhos de erro de `SubmitImage` que não foram executados; os números não representam cobertura completa dos handlers nem foram usados como meta percentual isolada. A medição anterior de 45 testes/48% continua acima como registro histórico.

## Investigação do handler `NodeService.SubmitImage` — 30/11/2026

Esta seção substitui os números de cobertura anteriores para a execução mais recente. O problema inicial não estava na lógica de `SubmitImage` nem no patch `subprocess` do coverage.py. O coverage iniciava nos processos filhos, mas a fixture tentava pará-los com `CTRL_BREAK_EVENT`; neste ambiente o evento não chegava ao console do filho e o fallback executava `taskkill /F` (código de saída 1), impedindo o `atexit` de salvar os dados. A correção é limitada ao harness: subprocessos de teste recebem `SLIC_TEST_SHUTDOWN=1` e `stdin=PIPE`; no modo de teste o servidor lê um sentinela e percorre seu encerramento normal. Os testes que simulam queda continuam usando encerramento forçado explicitamente. `.coveragerc` mantém `patch = subprocess, _exit` e o ambiente fixa coverage.py 7.18.0.

Cobertura final, com branches: 51 testes aprovados em 75,33 s; 75% global e 75% em `server.py` (coverage.py: 243/301 statements e 49/86 branches cobertos). O HTML atualizado está em `htmlcov/`.

### `SubmitImage`: linhas

Linhas executadas no relatório final: `111–117`, `121–124`, `128–129`, `132–134`, `136–137`, `140–142`, `146–147`, `151`, `158–159`, `163`, `176–177`, `179–183`, `186` e `188`.

Linhas executáveis ainda sem cobertura: `152`, `164–166`, `170`, `172`, `192–193` e `195`.

Os dois arcos condicionais reportados dentro do método foram exercitados nos dois sentidos: `116→117` (redirecionamento ao líder) / `116→121` (nó líder) e `136→137` (requisição duplicada) / `136→140` (requisição não duplicada). coverage.py não reportou arcos pendentes dentro de `SubmitImage`; os caminhos `except` não exercitados aparecem como statements faltantes.

### Comportamentos exercitados

- Submissão válida e conclusão distribuída; ID de compatibilidade quando `request_id` vem vazio.
- Redirecionamento gRPC enviado a um seguidor.
- Payload RGB malformado convertido em resposta `JOB_FAILED`.
- Repetição idempotente e conflito de mesmo ID com outro payload.
- Limite real de jobs ativos: um cálculo SLIC permanece ativo enquanto a submissão excedente recebe erro controlado.
- Falha sem worker utilizável e tomada de liderança por um nó de ID maior durante um job; o cliente recebe `JOB_INTERRUPTED`.

### Caminhos ainda pendentes

`152` é a resposta `FutureTimeout` para uma duplicata que expira enquanto a primeira execução ainda está ativa. Uma tentativa de teste com deadline curto terminou em `DEADLINE_EXCEEDED` antes de o cliente receber a resposta do handler, então não mantive esse teste instável. As linhas `164–172` são o corpo específico de `except LeadershipChanged`; o teste real de troca de líder foi exercitado, mas terminou pelo caminho de `RuntimeError` em `176–188`, depois que o coordenador perdeu workers utilizáveis. As linhas `192–195` são o catch-all de falhas internas inesperadas; não injetei uma exceção artificial apenas para cobri-las.

Nenhuma lógica do handler `SubmitImage` foi alterada. As únicas mudanças de produção em `server.py` nesta investigação são o modo de parada por sentinela restrito à variável de teste; a correção funcional foi no ciclo de vida dos processos do harness.
