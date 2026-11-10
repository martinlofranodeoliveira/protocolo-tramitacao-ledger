# Protocolo Tramitação Ledger

Laboratório de custódia administrativa sintética em Go e PostgreSQL 17. Enviar
um processo mantém a custódia na origem até o aceite do destino. Aceitar e
cancelar disputam a mesma pendência; um retry exato devolve o recibo original,
mesmo após novas mudanças de custódia.

[English](README.md) · [Contrato SDK](docs/SDK.md) · [Origem do código](docs/ORIGIN.md)

Serve para estudar uma entrega transacional, distinguir idempotência de revisão
esperada e verificar versões binárias imutáveis. Unidades e atores são
sintéticos, com fluxo pequeno e fixo. Não implementa SEI, NUP oficial, assinatura
jurídica, conformidade, BPMN ou integração externa.

O demo cria e remove um **cluster PostgreSQL novo, privado e próprio**. Não
aceita DSN, URL de banco, token, SQL, executável ou diretório do usuário.
`InitializeNew` serve somente para esse laboratório novo: cria um papel de
runtime no cluster e altera grants PUBLIC de esquema/banco. Não é instalador
não destrutivo de namespace para banco compartilhado ou existente.

## Executar o demo limitado

```sh
docker build -t protocolo-tramitacao-ledger:lab .
docker run --rm --network none --cap-drop ALL \
  --security-opt no-new-privileges --pids-limit 256 --memory 1g --cpus 2 \
  --read-only --tmpfs /tmp:rw,exec,nosuid,nodev,size=512m,uid=1000,gid=1000 \
  protocolo-tramitacao-ledger:lab protocolo-tramitacao-ledger demo --assert
```

Somente após todas as asserções e o fechamento, stdout contém exatamente:

```json
{"complete":true,"schema":"protocolo-demo/1"}
```

A CLI oferece somente `demo --assert` e `--help`; não lê stdin. O demo usa HTTP
loopback dentro do contêiner, sem expor porta, serviço público, administração
de tokens ou configuração. Uma execução bem-sucedida demonstra software local;
não oferece garantia de produção ou segurança.

Em checkout limpo com Docker, `sh scripts/check.sh` prepara a imagem, roda os
testes nativos e executa o demo. `sh scripts/check.sh prepare` reconstrói a partir
das imagens oficiais Go/PostgreSQL fixadas e dependências Go verificadas; pode
usar rede. `sh scripts/check.sh test` e `sh scripts/check.sh demo` reutilizam a
imagem sem rede nem host binds. O workflow público não exige imagem/tag privada
do laboratório.

## O que o ledger preserva

- Participantes fixos e vínculo de ator com unidade/papel. Outsider recebe o
  mesmo 404 fechado para processo existente ou ausente; auditor só lê.
- Uma transferência pendente. A origem conserva a custódia até o aceite.
  Devolução cria outra tramitação ligada a uma anterior aceita.
- Todas as versões de documentos, incluindo NUL e vazio. SHA-256 cobre os bytes
  exatos. Uma pendência fixa o manifesto ordenado das versões correntes.
- Estado, revisão, evento, contadores e recibo atômicos. A consulta do recibo
  vem antes da revisão/custódia atual, preservando retries antigos exatos.
- Exportação repeatable-read de processo, eventos, transferências e metadados
  de todas as versões, sem corpos, tokens, digests de credenciais ou retry keys.

Os tetos padrão são 16 processos, 128 revisões por processo, 16 documentos por
processo, 8 versões por documento, 256 KiB por versão, 2 MiB retidos por processo
e 16 MiB na instalação. Caps explícitos podem reduzir cada limite a zero; zero
nunca significa padrão. Documento vazio continua válido sob teto de bytes zero.
Send reserva uma revisão para aceitar ou cancelar. Os tetos são admissão lógica;
não limitam WAL, armazenamento físico ou tempo de execução do PostgreSQL.

## Verificação e limites

Testes SDK independentes exercitam recibos/hashes literais, replay após custódia
posterior, retenção binária, limites zero/exatos, corridas com barreiras nativas
e snapshot integral durante commit concorrente. Uma falha de constraint real
verifica rollback definido. Outro teste usa transporte Unix controlado: descarta
a resposta após o servidor confirmar COMMIT, exige `COMMIT_UNKNOWN` e resolve a
mutação pela mesma chave. Isso não simula queda de energia, toda falha de rede
ou PostgreSQL em produção.

O SDK toma emprestada uma `*pgx.Conn` real por Store, de uso exclusivo; o chamador
possui e fecha a conexão. Runtime usa LOGIN restrito, grants append-only e trigger
de imutabilidade documental. Administrador do banco/host pode alterar os dados.
A autorização está no aplicativo; não é prova de RLS ou isolamento multi-tenant
para quem possui a credencial PostgreSQL do runtime.

Foi qualificado somente o stack Linux x86_64 fixado de Go 1.27.3, pgx 5.12.0 e PostgreSQL
17.11. Notices genuínos completos ficam em `THIRD_PARTY`; a imagem runtime fixa
também retém seus notices de distribuição. Não há alegação de desempenho,
clientes, adoção ou uso em produção.
