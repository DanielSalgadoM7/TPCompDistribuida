# Validação de rede local em dois computadores Windows

Este roteiro executa dois nós gRPC em computadores diferentes na mesma rede. Ele documenta uma validação a ser feita pelo grupo; a conectividade entre máquinas ainda não foi executada neste ambiente.

## 1. Preparar os endereços

Em cada computador, abra PowerShell e execute:

```powershell
ipconfig
```

Anote o endereço IPv4 da interface conectada à rede local. No exemplo abaixo, o computador A usa `192.168.1.50` e o computador B usa `192.168.1.51`. Substitua esses dois endereços pelos IPs reais, de preferência reservados no roteador. Não use `127.0.0.1` na topologia compartilhada.

Instale o mesmo código, a mesma versão de Python e as dependências do projeto nos dois computadores. Abra PowerShell na pasta `slic-dist` em ambos.

## 2. Gravar a mesma topologia nos dois computadores

Na primeira execução, crie o ambiente e instale as dependências em cada computador, a partir de `slic-dist`:

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Use a mesma versão de Python nos dois computadores. Ative `.venv` novamente em cada terminal que executar um servidor ou cliente.

Execute este comando no computador A e no computador B. Ajuste os dois endereços do exemplo antes de executar e mantenha o conteúdo idêntico nos dois arquivos:

```powershell
@'
nodes:
  - {id: 1, host: 192.168.1.50, port: 50051}
  - {id: 2, host: 192.168.1.51, port: 50052}
listen_host: 0.0.0.0
timeouts:
  startup_delay: 3.0
  heartbeat_interval: 2.0
  heartbeat_rpc: 1.0
  election_rpc: 1.0
  election_announcement: 1.0
  election_wait: 5.0
  worker_rpc: 30.0
  client_submit: 180.0
  status_rpc: 1.0
retry:
  max_attempts: 3
  backoff_base: 0.05
  backoff_max: 0.5
  jitter: 0.02
  worker_cooldown: 0.5
  client_max_attempts: 30
  client_backoff_base: 0.2
  client_backoff_max: 1.0
jobs:
  ttl_seconds: 3600.0
  max_entries: 64
  request_cache_ttl: 600.0
  request_cache_entries: 32
  request_cache_bytes: 67108864
server:
  max_rpc_workers: 16
state_dir: .state
'@ | Set-Content -Encoding utf8 .\config.yaml
```

Todos os nós e o cliente usam os `host` da lista como endereços de destino. `listen_host: 0.0.0.0` faz cada servidor aceitar conexões IPv4 nas interfaces locais; a porta de escuta do processo é a porta associada ao seu ID. A eleição Bully consulta os demais nós da topologia, e os heartbeats e tarefas do coordenador usam esses mesmos endereços.

## 3. Liberar as portas no Firewall do Windows

Em cada computador, abra PowerShell **como administrador** e crie uma regra de entrada para as portas gRPC da topologia:

```powershell
New-NetFirewallRule -DisplayName 'SLIC Distribuido gRPC (rede privada)' -Direction Inbound -Action Allow -Protocol TCP -LocalPort 50051,50052 -Profile Private
```

Use o perfil de rede `Private` somente na rede local confiável. Se o Windows identificar a rede como `Public`, ajuste a classificação da rede primeiro; não amplie esta regra para todos os perfis. O tráfego de saída TCP padrão do Windows permite abrir os canais gRPC. Se uma política local restringir conexões de saída, libere também conexões de saída para as portas configuradas.

O protocolo atual usa gRPC sem TLS e sem autenticação. Faça esta validação apenas numa rede controlada. Não exponha as portas diretamente à Internet.

## 4. Iniciar os nós

No computador A, num PowerShell com diretório atual `slic-dist`, execute:

```powershell
python node/server.py --id 1 --config config.yaml
```

No computador B, num PowerShell com diretório atual `slic-dist`, execute:

```powershell
python node/server.py --id 2 --config config.yaml
```

Deixe ambos os processos rodando. Em um terceiro terminal de cada computador, confira a conectividade TCP para o outro nó (substitua o endereço conforme o computador):

```powershell
Test-NetConnection 192.168.1.51 -Port 50052
```

No computador B, teste também o computador A:

```powershell
Test-NetConnection 192.168.1.50 -Port 50051
```

`TcpTestSucceeded` deve ser `True`. Depois da eleição, consulte todos os nós a partir de qualquer computador:

```powershell
python scripts/check_cluster.py --config config.yaml
```

O comando deve listar os dois nós como prontos e com o mesmo líder e termo. Se a conexão TCP falhar, confira primeiro IP, máscara/rede, regra do Firewall, porta e se o servidor correspondente continua ativo. Se TCP funcionar e o status gRPC falhar, confira se o arquivo de configuração é idêntico e se os processos foram iniciados com o ID correto.

## 5. Submeter uma imagem

Com ambos os servidores ativos, execute a partir do computador A ou B:

```powershell
python client.py foto.jpg --config config.yaml --k 500 --m 10 --iter 10 --out resultado.png
```

O cliente precisa ter acesso à imagem `foto.jpg` no diretório atual. Para conferir os serviços sem submeter uma imagem, repita `python scripts/check_cluster.py --config config.yaml`.

## 6. Critério de validação do grupo

Registre no relatório a data, os dois IPs usados, a saída de `Test-NetConnection`, o resultado de `check_cluster.py` em ambos os computadores e se a submissão gerou `resultado.png`. Só depois dessa execução física o grupo poderá classificar a comunicação entre computadores como validada. O ajuste do endereço de escuta não comprova por si só a conectividade da LAN.
