# Análise da Dívida Ativa da União (1º e 2º Trimestres de 2026)

Este projeto analisa a base pública da Dívida Ativa da União, disponibilizada pela Procuradoria-Geral da Fazenda Nacional (PGFN), referente ao 1º e ao 2º trimestres de 2026. O trabalho vai da ingestão e tratamento dos arquivos brutos no Databricks até a construção de um painel interativo no Power BI, unificando dívidas tributárias (base SIDA), previdenciárias (INSS) e não tributárias (como multas administrativas, crédito rural, SPU e custas judiciais).

Ficam fora do recorte as dívidas de FGTS, que são publicadas em base separada, além de impostos estaduais e municipais (como ICMS, IPVA, IPTU e ISS), que não são cobrados pelo Governo Federal.

Um ponto importante para ler qualquer número deste projeto: a base mostra uma fotografia do estoque em aberto naquele trimestre, ou seja, tudo o que o governo tem direito a cobrar. Isso não significa dinheiro garantido em caixa, porque o total mistura dívidas em parcelamento ativo com cobranças travadas há anos na Justiça ou ligadas a empresas falidas.

## O problema de negócio

O estoque da Dívida Ativa da União está na casa dos trilhões de reais, mas a PGFN trabalha com equipe, orçamento e capacidade judicial limitados. Tratar todas as cobranças da mesma forma, especialmente levando milhões de dívidas pequenas para execução fiscal na Justiça, gera custo alto e retorno baixo.

A análise foi estruturada para responder a cinco perguntas práticas:

1. Qual é o tamanho real do estoque e como ele se movimentou do 1º para o 2º trimestre de 2026?
2. Qual é a saúde
