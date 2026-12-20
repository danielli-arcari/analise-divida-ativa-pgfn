# Análise da Dívida Ativa da União (1º e 2º Trimestres de 2026)

Este projeto analisa a base pública da Dívida Ativa da União, disponibilizada pela Procuradoria-Geral da Fazenda Nacional (PGFN), referente ao 1º e ao 2º trimestres de 2026. O trabalho vai da ingestão e tratamento dos arquivos brutos no Databricks até a construção de um painel interativo no Power BI, unificando dívidas tributárias (base SIDA), previdenciárias (INSS) e não tributárias (como multas administrativas, crédito rural, SPU e custas judiciais).

Ficam fora do recorte as dívidas de FGTS, que são publicadas em base separada, além de impostos estaduais e municipais (como ICMS, IPVA, IPTU e ISS), que não são cobrados pelo Governo Federal.

Um ponto importante para ler qualquer número deste projeto: a base mostra uma fotografia do estoque em aberto naquele trimestre, ou seja, tudo o que o governo tem direito a cobrar. Isso não significa dinheiro garantido em caixa, porque o total mistura dívidas em parcelamento ativo com cobranças travadas há anos na Justiça ou ligadas a empresas falidas.

Se você quiser uma leitura mais rápida e em linguagem simples, sem termos técnicos de Direito Tributário ou de Engenharia de Dados, o projeto também conta com uma apresentação em PowerPoint (`.pptx`) e um dicionário de dados para leigos disponíveis na pasta `docs/`.

## O problema de negócio

O estoque da Dívida Ativa da União está na casa dos trilhões de reais, mas a PGFN trabalha com equipe, orçamento e capacidade judicial limitados. Tratar todas as cobranças da mesma forma, especialmente levando milhões de dívidas pequenas para execução fiscal na Justiça, gera custo alto e retorno baixo.

A análise foi estruturada para responder a cinco perguntas práticas:

1. Qual é o tamanho real do estoque e como ele se movimentou do 1º para o 2º trimestre de 2026?
2. Qual é a saúde real dessa carteira e quanto dela já está na Justiça?
3. Quanto da fila de processos judiciais corresponde a dívidas de baixo valor (até R$ 20 mil)?
4. Onde o dinheiro está concentrado (estados, tributos e grandes devedores)?
5. Quais medidas de gestão fazem mais sentido diante desses números?

## Tratamento dos dados no Databricks

O volume bruto dos dois trimestres passa de 95 milhões de linhas somando os 24 arquivos CSV baixados direto do portal da PGFN. Carregar isso sem tratamento no Power BI deixaria o modelo pesado e lento, então todo o pipeline foi organizado no Databricks usando PySpark, SQL e Delta Lake na arquitetura Medallion.

**Camada Bronze:** os 24 CSVs foram carregados em uma única tabela Delta (95.234.878 linhas ao todo), mantendo os dados originais intactos e fazendo apenas a padronização do nome da coluna de receita entre a base tributária e a previdenciária. Logo no diagnóstico inicial apareceu um ponto crítico: a base SIDA repete o valor integral da dívida para o devedor principal e para cada corresponsável ou solidário. Somar todas as linhas dobraria artificialmente o estoque (passando de R$ 6,5 trilhões). Por isso, todas as análises consideram apenas o devedor principal, garantindo uma linha por inscrição em cada trimestre e categoria.

**Camada Silver:** limpeza de tipos, remoção de duplicatas exatas, padronização de textos e tratamento das 6.958 datas vazias da base previdenciária (que vêm marcadas como `01/01/1000` na origem e viram nulo). Foi também nesta etapa que a base SIDA passou por uma reclassificação jurídica a partir da coluna `RECEITA_PRINCIPAL`, separando o que é de fato tributário do que é crédito não tributário (multas da CLT, crédito rural, SPU, custas, honorários, FINAM, FINOR, PROEX e multas administrativas). Todas as regras de privacidade da LGPD também foram aplicadas aqui.

**Camada Gold:** criação das tabelas dimensionais e de tabelas pré-agregadas pensadas para o Power BI trabalhar em modo Import com boa performance (`fato_resumo_divida`, `gold_mapa_divida_pj`, `gold_fluxo_trimestral`, `gold_top_devedores` e `gold_top_devedores_tributos`). Métricas que pesariam no DAX ou que não são aditivas, como mediana por estado e cruzamento de inscrições entre o 1º e o 2º trimestres, já chegam calculadas do Spark.

## Decisões de modelagem no Power BI

A base do modelo é um Star Schema clássico ao redor da fato central (`f_divida_ativa`), conectada às dimensões `d_trimestre`, `d_localidade`, `d_situacao`, `d_tipo_divida` e `d_calendario`. A partir daí, três decisões técnicas foram fundamentais para o painel funcionar sem distorções:

* **Por que o modelo virou um Snowflake parcial (`d_categoria`):** as tabelas agregadas vindas da camada Gold (`mapa_pj`, `top_devedores` e `fluxo_trimestral`) têm granularidades diferentes da fato principal e não descem até o nível de `ID_TIPO_DIVIDA`. Em vez de forçar relacionamentos muitos para muitos, espalhar `TREATAS` em várias medidas DAX ou obrigar quem usa o painel a clicar em dois filtros diferentes na mesma tela, criei uma dimensão conformada pequena (`d_categoria`, com apenas 3 linhas). Ela conecta todas as tabelas em relacionamento `1:*` de direção única, sem perda de performance.
* **Trava de seleção única no trimestre (estoque não se soma):** dívida ativa é saldo, não é venda mensal. Somar o 1º trimestre com o 2º duplicaria quem continuou devendo nos dois períodos. Por isso o filtro `Trimestre de Referência` trabalha em seleção única (padrão no 2º Trimestre) e a comparação entre T1 e T2 fica isolada na tabela `fluxo_trimestral`.
* **Chave composta no Raio X do Devedor (`CHAVE_DEVEDOR`):** uma mesma empresa pode aparecer em mais de uma categoria (por exemplo, Tributária e Previdenciária) e nos dois trimestres. Para ligar `top_devedores` a `top_devedores_tributos` em relacionamento `1:*` limpo, criei a chave composta `ID_DEVEDOR | TRIMESTRE_REFERENCIA | CATEGORIA_DIVIDA`. Escolhi o separador `|` porque os próprios CNPJs já possuem hífen.

![Modelagem de Dados](assets/modelagem.png)

## Principais achados (2º Trimestre de 2026)

* **Tamanho e composição do estoque:** o total chegou a R$ 3.441,82 bilhões em 34,45 milhões de inscrições (83,48% Tributária, 13,95% Previdenciária e 2,57% Não Tributária). Do 1º para o 2º trimestre, a dívida tributária cresceu em volume de inscrições, enquanto a previdenciária encolheu levemente.
* **Peso da judicialização:** 79,41% do valor total (R$ 2,73 trilhões) já está em execução fiscal. Na categoria Previdenciária, esse índice chega a 88%.
* **Gargalo das dívidas de baixo valor:** existem 3.730.309 inscrições ajuizadas com valor igual ou inferior a R$ 20 mil. Elas representam 47,7% do volume de processos na Justiça, mas uma fatia muito pequena do valor financeiro em jogo.
* **Potencial de recuperação:** a faixa de Média Chance concentra R$ 2.198,65 bilhões (63,88% do estoque), sendo o principal espaço para negociação. Já a faixa de Baixa Chance / Irrecuperável soma R$ 91,84 bilhões (2,67%).
* **Concentração nos maiores devedores:** os 10 maiores devedores nacionais concentram 7,9% de toda a dívida ativa em poucas inscrições, quase 100% judicializadas. Dentro desse grupo, 11,5% do montante está ligado a empresas falidas ou em massa falida.
* **Problema de qualidade na origem:** a classificação "Não Informado" aparece como a 3ª maior origem da dívida (R$ 458,37 bilhões), mostrando uma lacuna relevante de preenchimento na base pública.

## Estrutura do dashboard

O painel pode ser acessado diretamente no [Power BI Service](https://app.powerbi.com/groups/2478fa01-7652-4b35-af9e-a75dd3598fac/reports/93fcd3cf-2614-406c-8a39-fe343c4b1024/4eec4cc260257cd431c8?language=pt-BR&experience=power-bi) e foi dividido em cinco páginas, saindo do panorama geral até chegar às ações práticas.

### 1. Visão Geral
Reúne o estoque consolidado, quantidade de inscrições, ticket médio, taxa global de judicialização, divisão por tipo de pessoa e categoria, além do fluxo entre o 1º e o 2º trimestres (permanência, novas entradas, saídas e quebras de acordo).

![Visão Geral](assets/visao_geral.png)

### 2. Saúde e Judicialização
Mostra a distribuição do estoque por potencial de recuperação, a proporção de valores ajuizados em cada categoria e o destaque para o volume de inscrições ajuizadas de até R$ 20 mil.

![Saúde e Judicialização](assets/saude_judicializacao.png)

### 3. Perfil e Mapa
Cruza a distribuição geográfica por estado (com São Paulo liderando em volume financeiro), as maiores origens da dívida por tributo e o ranking dos maiores devedores nacionais, incluindo o peso de empresas em falência.

![Perfil e Mapa](assets/perfil_mapa.png)

### 4. Raio X do Devedor
Funciona por busca direta da razão social ou por detalhamento (drill-through) clicando com o botão direito em qualquer empresa na aba Perfil e Mapa. Exibe o valor total, a quantidade de inscrições, o percentual do valor já ajuizado (calculado sobre o dinheiro e não sobre a contagem de processos, porque o risco está no montante) e a abertura exata por tributo.

![Raio X do Devedor](assets/raioX_devedor.png)

### 5. Recomendações
Conecta quatro indicadores dinâmicos do próprio modelo a medidas concretas de gestão: desjudicialização de créditos de até R$ 20 mil com base na Portaria MF nº 75/2012 e no Tema 1.184 do STF (priorizando protesto em cartório, negativação e parcelamento no portal Regularize), foco em transação tributária para o estoque de Média Chance, atuação judicial dedicada ao Top 10 e massas falidas, e saneamento da carteira de Baixa Chance.

![Recomendações](assets/recomendacoes.png)

## Privacidade e cuidados com a LGPD

A LGPD protege dados de pessoas físicas, e não dados de empresas (CNPJ e razão social são públicos). Mesmo trabalhando com uma base aberta do Governo Federal, apliquei o princípio da minimização:

* Na camada Silver, o CPF de pessoa física é convertido em um código anônimo com `SHA-256` e salt, e o nome da pessoa física é descartado.
* O número da inscrição, que identifica um débito específico, fica fora da tabela que alimenta a camada Gold.
* No painel, dados de pessoas físicas aparecem somente em totais agrupados, sem permitir a identificação de nenhum cidadão.
* Nenhum arquivo bruto da PGFN é publicado neste repositório.

## Limitações e próximos passos

* A base aberta utilizada não traz o rating oficial de capacidade de pagamento (CAPAG) da PGFN. Por isso, a classificação de potencial de recuperação usada no painel é uma estimativa construída a partir da situação da inscrição. Incorporar o CAPAG oficial seria o próximo passo natural para refinar essa leitura.
* A base também não inclui o CNAE das empresas, o que impede a análise por setor econômico sem o cruzamento com a base pública de CNPJs da Receita Federal.
* Vale uma investigação específica sobre os R$ 458,37 bilhões classificados como "Não Informado" para melhorar a rastreabilidade por tributo.

## Arquivos, código e documentação

* [Acessar o dashboard online no Power BI Service](https://app.powerbi.com/groups/2478fa01-7652-4b35-af9e-a75dd3598fac/reports/93fcd3cf-2614-406c-8a39-fe343c4b1024/4eec4cc260257cd431c8?language=pt-BR&experience=power-bi)
* [Download do arquivo Power BI (.pbix na aba Releases)](https://github.com/danielli-arcari/analise-divida-ativa-pgfn/releases/latest)
* [Apresentação executiva do projeto em PowerPoint para público não técnico (.pptx na pasta docs)](docs/)
* [Dashboard Power BI exportado em PDF](docs/Projeto_divida_ativa_uniao_2026_PDF.pdf)
* [Roteiro técnico e dicionário de dados para leigos (PDFs na pasta docs)](docs/)
* [Notebook no Databricks com o pipeline completo (.ipynb)](arquivo_databricks/)

## Fonte dos dados

Os dados originais são públicos e podem ser consultados no [Portal de Dados Abertos da PGFN](https://www.gov.br/pgfn/pt-br/assuntos/divida-ativa-da-uniao/transparencia-fiscal-1/dados-abertos).

## Autora

**Danielli Arçari**
Analista de Dados | Microsoft Certified DP-900 | Power BI | SQL | Databricks | Python

* [LinkedIn](https://www.linkedin.com/in/danielliarcari)
* [Portfólio](https://danielliarcari.vercel.app)
