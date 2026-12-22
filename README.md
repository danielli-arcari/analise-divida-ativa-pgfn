# Análise da Dívida Ativa da União (1º e 2º Trimestres de 2026)

Este projeto transforma os dados públicos da dívida ativa da União, publicados pela Procuradoria-Geral da Fazenda Nacional (PGFN), em um painel de análises que qualquer pessoa consegue entender. A pergunta que guia tudo é simples: quanto o Brasil tem a receber, quem deve e o que realmente dá para recuperar.

Eu construí tudo em uma única esteira no Databricks: da ingestão dos arquivos brutos da PGFN até o dashboard interativo no Power BI. Cada número do painel foi conferido contra a base de dados antes de subir para a tela.

## O que é dívida ativa?

Pense no boleto de imposto que ninguém pagou. Quando esse atraso se acumula, o governo registra a dívida oficialmente para poder cobrar. Esse registro é a inscrição em dívida ativa.

- **Dívida ativa** é todo imposto, taxa ou contribuição que o governo federal não recebeu e está oficialmente inscrito para cobrança.
- **Inscrição** é cada uma dessas dívidas registradas. Nos trimestres analisados são dezenas de milhões delas.
- **Ajuizada** é a dívida que saiu da fase administrativa e virou processo na Justiça. Antes disso, o governo cobra por carta, acordo e negativação.

## O painel em números

| Indicador | Valor |
| --- | --- |
| Estoque total de dívida ativa | R$ 3,44 trilhões (2º trimestre) |
| Inscrições em dívida ativa | 34,5 milhões |
| Valor já ajuizado | 79,4% do estoque |
| Inscrições de até R$ 20 mil | 51,8 milhões (somando os 2 trimestres), 86,6% ainda fora da Justiça |
| Top 10 maiores devedores | 7,9% de toda a dívida, e 21,3% desse valor está em empresas falidas |
| Idade média da dívida | 3,7 anos |

## O que você encontra aqui

- **[Notebook do projeto](arquivo_databricks/Analise_Divida_Ativa_v2.ipynb)**: o passo a passo completo, do download dos zips no site da PGFN até as tabelas finais que alimentam o painel. O caderno está comentado em português, célula por célula, para ser lido e reexecutado.
- **[Imagens do painel](assets)**: os prints das 5 páginas do dashboard, uma por tema:
  - [Visão geral](assets/visao_geral.png)
  - [Saúde e judicialização](assets/saude_judicializacao.png)
  - [Perfil e mapa](assets/perfil_mapa.png)
  - [Raio X do devedor](assets/raioX_devedor.png)
  - [Recomendações](assets/recomendacoes.png)
  - [Modelagem de dados](assets/modelagem.png)
- **[Documentação](docs)**: o registro de todas as decisões de análise e modelagem, e um guia de estudo que explica o projeto em linguagem acessível, com as perguntas que uma banca faria.
- **[Painel interativo no Power BI](COLE_AQUI_O_LINK_DO_POWER_BI)**: o dashboard publicado, com filtros por trimestre, categoria e região.

## Como os dados foram tratados

- **Fonte:** dados abertos da [PGFN](https://dadosabertos.pgfn.gov.br), bases tributária (SIDA) e previdenciária (INSS), do 1º e do 2º trimestre de 2026. Juntas, somam mais de 95 milhões de linhas.
- **Privacidade (LGPD):** a base é pública, mas apliquei o princípio da minimização. O CPF de pessoa física virou um código anônimo e os nomes foram descartados. Apenas empresas mantêm razão social, porque CNPJ é dado público.
- **Modelagem:** os dados chegam bagunçados e saem organizados em um star schema, o formato que o Power BI espera. Uma tabela central de fatos, cercada por dimensões de calendário, situação, devedor, localidade e tipo de dívida.

## Como garanto que os números estão certos

Este é o cuidado que mais me orgulha neste projeto. Nenhum número entrou no painel sem conferência:

- Cada card foi validado contra a base de dados, ao centavo.
- A auditoria encontrou problemas reais e os corrigiu, como uma ligação entre tabelas que podia multiplicar valores (o famoso fan trap) e uma medida que havia sumido em silêncio.
- Os números críticos foram calculados por dois caminhos independentes, e os valores bateram.

## Principais descobertas

- O estoque cresce mais rápido do que a judicialização: a pilha de dívidas subiu 3,9% em um trimestre, mas a parte que vai para a Justiça cresceu só 2,9%. A via administrativa está absorvendo o crescimento.
- Poucos devem quase tudo: 1,3% das inscrições, as acima de R$ 100 milhões, concentram R$ 1,74 trilhão.
- No outro extremo, 51,8 milhões de inscrições valem até R$ 20 mil, e a grande maioria nunca virou processo. Processar dívida minúscula custa mais do que ela vale.
- Uma parte do dinheiro não volta: 21,3% do valor dos 10 maiores devedores está em empresas falidas. Reconhecer isso é governança.

## Recomendações

1. **Curto prazo:** desjudicializar os processos de até R$ 20 mil e resolver por acordo administrativo, amparado pela Portaria MF 75/2012 e pelo Tema 1.184 do STF.
2. **Caixa:** converter em arrecadação o que já está em negociação (R$ 2,25 trilhões em Alta Chance), priorizando os tributos de maior fluxo.
3. **Realismo:** reconhecer a Baixa Chance (R$ 180 bilhões) e liberar o esforço de cobrança preso a créditos irrecuperáveis.
4. **Foco:** tratar a Média Chance (R$ 4,32 trilhões, o maior bloco) com metas realistas para os procuradores.

## Sobre a autora

Sou a Danielli Arçari, analista de dados em transição de carreira. Este projeto faz parte do meu portfólio e da minha preparação para a certificação PL-300. Meu portfólio completo está [aqui](https://danielliarcari.vercel.app).

## Fonte dos dados

- [Dados abertos da PGFN](https://dadosabertos.pgfn.gov.br): bases oficiais da dívida ativa não previdenciária (SIDA) e previdenciária.

