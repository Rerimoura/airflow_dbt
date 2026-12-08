# Power BI sobre os marts do Snowflake

![Dashboard](powerbi-dashboard.png)

## Conexão

*Obter dados → Snowflake*:

| Campo | Valor |
|---|---|
| Servidor | `ORG-CONTA.snowflakecomputing.com` |
| Warehouse | `WH_SCHIPHOL` |
| Modo | Import |
| Opções avançadas: Role | `SCHIPHOL_BI` (somente leitura) |
| Credenciais | Banco de dados: `POWERBI_USER` e senha |

Tabelas: `MART_AIRLINE_DAILY`, `MART_DESTINATION_DAILY` e `MART_PIPELINE_STATUS`, do schema `SCHIPHOL_DBT_MARTS`. O Power BI não guarda a senha dentro do `.pbix`.

## Modelo

- Tabela de datas, ligada às duas tabelas de fato por `SCHEDULE_DATE` (um para muitos) e marcada como tabela de data:

```dax
Calendario =
ADDCOLUMNS (
    CALENDAR ( MIN ( MART_AIRLINE_DAILY[SCHEDULE_DATE] ), MAX ( MART_AIRLINE_DAILY[SCHEDULE_DATE] ) ),
    "Ano", YEAR ( [Date] ),
    "Mês", FORMAT ( [Date], "yyyy-MM" )
)
```

- As colunas `AVG_DELAY_MINUTES` e `DELAYED_SHARE` são razões por linha: ficam ocultas e o relatório usa medidas, para não somar ou tirar média de média.

## Medidas

```dax
Voos = SUM ( MART_AIRLINE_DAILY[FLIGHTS] )

Voos com horário real = SUM ( MART_AIRLINE_DAILY[FLIGHTS_WITH_ACTUALS] )

Voos atrasados = SUM ( MART_AIRLINE_DAILY[DELAYED_FLIGHTS] )

% Atrasados = DIVIDE ( [Voos atrasados], [Voos com horário real] )

Atraso médio (min) =
DIVIDE (
    SUMX ( MART_AIRLINE_DAILY, MART_AIRLINE_DAILY[AVG_DELAY_MINUTES] * MART_AIRLINE_DAILY[FLIGHTS_WITH_ACTUALS] ),
    [Voos com horário real]
)

Voos (destino) = SUM ( MART_DESTINATION_DAILY[FLIGHTS] )

% Atrasados (destino) =
DIVIDE ( SUM ( MART_DESTINATION_DAILY[DELAYED_FLIGHTS] ), SUM ( MART_DESTINATION_DAILY[FLIGHTS_WITH_ACTUALS] ) )
```

### Pareto de companhias (visual "Voos por Companhia Aérea")

```dax
Voos Acumulado % =
VAR VoosAtual = [Voos]
VAR TabelaRank =
    ADDCOLUMNS (
        ALLSELECTED ( MART_AIRLINE_DAILY[AIRLINE_NAME] ),
        "@Voos", CALCULATE ( [Voos] )
    )
VAR TotalGeral =
    SUMX ( TabelaRank, [@Voos] )
VAR AcumuladoAteAqui =
    SUMX ( FILTER ( TabelaRank, [@Voos] >= VoosAtual ), [@Voos] )
RETURN
    DIVIDE ( AcumuladoAteAqui, TotalGeral )

Qtd Companhias =
CALCULATE (
    DISTINCTCOUNT ( MART_AIRLINE_DAILY[AIRLINE_NAME] ),
    ALLSELECTED ( MART_AIRLINE_DAILY[AIRLINE_NAME] )
)

Qtd Companhias até 80% =
VAR TabelaVoos =
    ADDCOLUMNS (
        ALLSELECTED ( MART_AIRLINE_DAILY[AIRLINE_NAME] ),
        "@Voos", CALCULATE ( [Voos] )
    )
VAR TotalGeral =
    SUMX ( TabelaVoos, [@Voos] )
VAR TabelaAcumulada =
    ADDCOLUMNS (
        TabelaVoos,
        "@Acumulado",
        VAR VoosDaLinha = [@Voos]
        RETURN
            DIVIDE ( SUMX ( FILTER ( TabelaVoos, [@Voos] >= VoosDaLinha ), [@Voos] ), TotalGeral )
    )
RETURN
    COUNTROWS ( FILTER ( TabelaAcumulada, [@Acumulado] < 0.8 ) ) + 1

Voos até 80% =
VAR TabelaVoos =
    ADDCOLUMNS (
        ALLSELECTED ( MART_AIRLINE_DAILY[AIRLINE_NAME] ),
        "@Voos", CALCULATE ( [Voos] )
    )
VAR TotalGeral =
    SUMX ( TabelaVoos, [@Voos] )
VAR TabelaAcumulada =
    ADDCOLUMNS (
        TabelaVoos,
        "@Acumulado",
        VAR VoosDaLinha = [@Voos]
        RETURN
            DIVIDE ( SUMX ( FILTER ( TabelaVoos, [@Voos] >= VoosDaLinha ), [@Voos] ), TotalGeral )
    )
VAR QtdAte80 =
    COUNTROWS ( FILTER ( TabelaAcumulada, [@Acumulado] < 0.8 ) ) + 1
VAR TabelaTop =
    TOPN ( QtdAte80, TabelaAcumulada, [@Voos], DESC )
RETURN
    SUMX ( TabelaTop, [@Voos] )

% Companhias até 80% = DIVIDE ( [Qtd Companhias até 80%], [Qtd Companhias] )

Subtítulo Pareto =
FORMAT ( [% Companhias até 80%], "percent" )
&
" das companhias ( "
&
[Qtd Companhias até 80%]
&
" de "
&
[Qtd Companhias]
&
" ) "
&
"representam 80% dos voos, com "
&
FORMAT ( [Voos até 80%], "#,0" )
&
" do total de "
&
FORMAT ( [Voos], "#,0" )
```

`Voos` por `AIRLINE_NAME` (colunas, ordenado decrescente) + `Voos Acumulado %` (linha, eixo secundário) formam o gráfico de Pareto; `Subtítulo Pareto` está ligado dinamicamente ao subtítulo desse visual.

## Leitura do relatório

Atrasado é todo voo com mais de 15 minutos após o horário programado, e "voos" são registros operados (códigos compartilhados excluídos no dbt). Companhias com poucos voos aparecem com 100% de atraso por amostra pequena; para ranking, filtre um volume mínimo.
