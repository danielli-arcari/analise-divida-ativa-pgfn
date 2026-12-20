# Análise da Dívida Ativa da União (1º e 2º Trimestres de 2026)

Este projeto analisa a base pública da Dívida Ativa da União, disponibilizada pela Procuradoria-Geral da Fazenda Nacional (PGFN), referente ao 1º e ao 2º trimestres de 2026. O trabalho vai da ingestão e tratamento dos arquivos brutos no Databricks até a construção de um painel interativo no Power BI, unificando dívidas tributárias (base SIDA), previdenciárias (INSS) e não tributárias (como multas administrativas, crédito rural, SPU e custas judiciais).

Ficam fora do recorte as dívidas de FGTS, que são publicadas em base separada, além de impostos estaduais e municipais (como ICMS, IPVA, IPTU e ISS), que não são cobrados pelo Governo Federal.

Um ponto importante para ler qualquer número deste projeto: a base mostra uma fotografia do estoque em aberto naquele trimestre, ou seja, tudo o que o governo tem direito a cobrar. Isso não significa dinheiro garantido em caixa, porque o total mistura dívidas em parcelamento ativo com cobranças travadas há anos na Justiça ou ligadas a empresas falidas.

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
* **Chave composta no Raio X do Devedor (`CHAVE_DEVEDOR`):** uma mesma empresa pode aparecer em mais de uma categoria (por exemplo, Tributária e Previdenciária) e nos dois trimestres. Para ligar `top_devedores` a `top_devedores_tributos` em relacionamento `1:*` limpo, criei a
