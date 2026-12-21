# Como usar o TopVenues

[English](GUIDE.md) · [Página do projeto](https://sidneibarbieri.github.io/topVenues/?lang=pt)

O TopVenues reúne os artigos publicados de 2019 a 2026 em 20 veículos de
cibersegurança (ACM CCS, IEEE S&P, USENIX Security, NDSS e mais 16) num
snapshot congelado, com SHA-256. Você busca, vê tendências, descobre quem
publica sobre um tema e exporta as referências, e qualquer pessoa consegue
refazer a mesma lista.

Este guia é organizado por tarefa: cada uma mostra os cliques na interface, o
comando equivalente e o que você leva ao final.

## Primeiro, sem instalar nada

A [caixa de busca da página do projeto](https://sidneibarbieri.github.io/topVenues/?lang=pt#try)
roda no navegador, sobre o mesmo snapshot. Ela busca no título ou nos autores
com a mesma regra da linha de comando, mostra os artigos por ano, os veículos e
os autores mais frequentes, e baixa o BibTeX (idêntico ao que a ferramenta
exporta) ou um CSV. Ela também escreve a frase de método com versão, perfil e
SHA-256.

Instale a ferramenta quando precisar de busca nos resumos, ordenação por
relevância, tendências, Radar de pesquisadores, notas de leitura ou o sinal
precoce.

## Instalar em três passos

Requisitos: Python 3.11–3.14 e Git. Sem conta, chave de API ou GPU.

**macOS e Linux**

```bash
git clone --depth 1 --branch v1.16.6 https://github.com/sidneibarbieri/topVenues.git
cd topVenues
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-frozen.txt
python -m streamlit run web/app.py
```

**Windows (PowerShell)**

```powershell
git clone --depth 1 --branch v1.16.6 https://github.com/sidneibarbieri/topVenues.git
cd topVenues
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-frozen.txt
python -m streamlit run web/app.py
```

O navegador abre `http://localhost:8501`. Das próximas vezes, basta ativar o
`.venv` e rodar a última linha. Sem Git, baixe o
[ZIP da versão](https://github.com/sidneibarbieri/topVenues/archive/refs/tags/v1.16.6.zip).
Com Docker, `docker compose up` sobe a mesma interface. Para conferir tudo (o
SHA-256 do snapshot e a suíte de testes), rode `bash reproduce.sh --profile
security-20-v6` ou `reproduce.ps1` no Windows.

A interface fala português e inglês; a troca fica no topo da barra lateral.

Os comandos abaixo rodam dentro da pasta `topVenues`, com o `.venv` ativo.

## 1. Achar trabalhos relacionados para o seu artigo

1. Abra a **Busca**.
2. Digite o tema em **Busca ranqueada (BM25)**. Para ficar só com ACM CCS,
   IEEE S&P, USENIX Security e NDSS, escolha **Security top-4** em **Nível dos
   veículos**.
3. Clique numa linha: **Detalhes do artigo** mostra o resumo, o DOI e a
   entrada BibTeX com o `\cite{}`.
4. **Exportar BibTeX** baixa todos os resultados.

```bash
python -m src.cli --profile security-20-v6 search --rank "memory safety" --tier-scope "Security top-4" --limit 20
python -m src.cli --profile security-20-v6 export --format bibtex -T "memory safety" \
  --tier-scope "Security top-4" -o related.bib
```

Você leva uma lista de leitura ordenada por relevância e um `.bib` para o
Overleaf (envie o arquivo e use `\bibliography{related}`), o Zotero ou o
Mendeley (*Arquivo → Importar*).

## 2. Montar o conjunto de candidatos de uma revisão sistemática

1. Na **Busca**, mantenha **Todos os veículos declarados**, a menos que o
   protocolo justifique um escopo menor.
2. Combine **Tema / tecnologia** (título ou resumo), **Ano** e, em **Resumo e
   citação**, escolha **Tem resumo** em **Disponibilidade / tamanho do resumo**
   quando a triagem precisar do resumo.
3. **Exportar CSV** e faça a triagem numa planilha ou no Rayyan. Ou marque
   status, etiquetas e notas em **Suas notas** e use **Exportar notas**.
4. Na seção de método, informe versão, perfil e SHA-256.

```bash
python -m src.cli --profile security-20-v6 export --format csv -T "ransomware" -o candidates.csv
```

Modelo para a seção de método:

> Em AAAA-MM-DD, consultamos o TopVenues v1.16.6 (perfil security-20-v6;
> snapshot SHA-256 bce4d3166c1bbe5ff67a940f6a3f3d9c20adfd9418ca3a1e3dd0746bb83b95d5),
> que reúne 15.286 registros de 20 veículos de 2019 a 2026. Selecionamos os
> registros cujo título ou resumo contém “…”, o que resultou em *N* registros.

O TopVenues fixa o denominador; a decisão de inclusão continua sendo sua.

## 3. Ver se um tema está crescendo

1. Abra **Análises** e vá até **Tendência de um tema**.
2. Digite o tema e escolha o **Nível dos veículos**.
3. Leia os dois gráficos: artigos por ano e fração do corpus daquele ano. Use a
   fração ao comparar anos, porque os veículos publicam mais a cada ano.

Cada barra leva aos artigos que a sustentam. O último ano está incompleto: o
DBLP ainda não listava todos os anais de 2026 quando o snapshot foi gerado.

## 4. Descobrir quem pesquisa um tema

1. Abra **Análises** e vá até **Radar de pesquisadores**.
2. Digite o tema; escolha qualquer autor, primeiro ou último, e o nível dos
   veículos.
3. Escolha um nome para ver a trajetória anual e os coautores diretos.
   **Baixar lista de autores (CSV)** guarda a lista.

```bash
python -m src.cli --profile security-20-v6 authors --topic "fuzzing" --tier-scope "Security top-4" --position last
```

A contagem usa a identidade exata do DBLP e conta artigos neste corpus; não
mede qualidade nem impacto. Útil para achar orientador, banca, colaboradores
ou palestrantes.

## 5. Começar pelos artigos premiados

1. Na **Busca**, abra **Prêmios** e marque **Só artigos premiados**.
2. Acrescente um tema, ou deixe em branco para listar todos os prêmios.

```bash
python -m src.cli --profile security-20-v6 search --award -T "privacy"
```

Os prêmios (Best e Distinguished Paper) vêm das páginas oficiais dos veículos
que os publicam.

## 6. Acompanhar preprints novos

1. Abra o **Sinal precoce**: preprints recentes do arXiv `cs.CR` com um coautor
   que já publicou no top-4, atualizados toda semana.
2. Para acompanhar pessoas específicas, baixe uma lista de acompanhamento no
   **Radar de pesquisadores** e compare com uma versão posterior
   (`scripts/evaluate_watchlist.py`).

```bash
python -m src.cli radar --limit 20
```

É um sinal de triagem medido no artigo da trilha principal, não um juízo de
qualidade. Os nomes são casados pela grafia: confirme a identidade antes de
citar.

## 7. Mapear para onde vai a atenção de uma área

Escreva os temas que interessam num YAML pequeno (um nome e alguns padrões
cada; `docs/taxonomies/attack-surfaces.yaml` é um exemplo) e peça o mapa:

```bash
python -m src.cli landscape --taxonomy docs/taxonomies/attack-surfaces.yaml --tier-scope "Security top-4"
```

Cada célula é a fração dos artigos daquele ano cujo título ou resumo menciona o
tema, então o crescimento do corpus não se confunde com crescimento do tema. A
tabela também mostra o quanto a atenção está concentrada e, se o arquivo trouxer
uma distribuição de `reference` (por exemplo, o que atacantes exploram), a
distância entre as duas. `--json-out` salva todos os números. Menção não é o
assunto do artigo: leia uma amostra antes de relatar uma fração como volume de
trabalho.

## 8. Comparar pesquisa e exploração documentada

Abra **Inteligência de pesquisa** e mantenha **Dispositivos de perímetro** e
**Qwen**. Entre os artigos classificados em uma das oito superfícies, 119 de
1.975 (6,0%) estudam o perímetro. No catálogo de vulnerabilidades com exploração
conhecida da CISA (KEV), são 270 de 1.571 (17,2%). Troque para **Project Zero**:
8 de 400 (2,0%). A diferença (artigos menos registros) passa de −11,2 para +4,0
pontos percentuais. As fontes cobrem populações distintas e não medem a frequência de incidentes.

```bash
python -m src.cli --profile security-20-v6 surfaces --surface edge --model qwen --record p0 > surfaces.json
```

O JSON separa duas perguntas:

- `study` usa os dados do [Streetlight](https://arxiv.org/abs/2612.22662v1)
  (tabelas 2 e 11, 6.098 artigos de 2019 a 2026). Troque para Mistral para ver
  o efeito do classificador. As proporções e a divergência de Jensen–Shannon
  usam contagens publicadas, sem executar modelos nem acessar outro repositório.
  A auditoria dos gateways trata apenas do perímetro.
- `mentions` busca termos nos títulos e resumos das quatro conferências de segurança
  do recorte local. Confira o campo e abra o registro no DBLP. A menção pode ser
  incidental. Observe os resumos ausentes e os anos parciais antes de comparar anos.
  Os preprints sinalizados vêm de uma base separada do radar, quando disponível.
  Os filtros de ano e campo afetam só a tela. O JSON inclui todos os candidatos da superfície.

## Só os dados, ou com um assistente de IA

O mesmo snapshot está em Parquet no
[Hugging Face](https://huggingface.co/datasets/sidneibarbieri/topvenues):

```python
from datasets import load_dataset

corpus = load_dataset("sidneibarbieri/topvenues", split="train")
```

O Claude Code ou o Codex usam a linha de comando e respondem a partir do
snapshot; veja [AI_ASSISTANTS.md](AI_ASSISTANTS.md).

## Como citar

Usou o TopVenues para buscar, montar um corpus, exportar referências ou
ranquear autores? Cite o artigo do Salão de Ferramentas do SBSeg 2026
(DOI [10.5753/sbseg_estendido.2026.33733](https://doi.org/10.5753/sbseg_estendido.2026.33733))
e informe a versão e o perfil, por exemplo `v1.16.6 · security-20-v6`. O
BibTeX está no [README](../README.md#citation).

Dúvidas ou problemas: abra uma [issue](https://github.com/sidneibarbieri/topVenues/issues),
em português ou inglês.
