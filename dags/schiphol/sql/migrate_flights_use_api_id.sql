-- Migração única: a tabela flights passa a usar o id da API da Schiphol como chave primária.
-- Rode UMA vez no banco schiphol_db (DBeaver) antes de disparar a DAG schiphol_flights.
--
-- As linhas antigas têm id sequencial (sem relação com o id da API) e se repetiam a cada
-- execução, então a tabela é recriada. Os voos voltam na próxima execução da DAG.
DROP TABLE IF EXISTS flights;

-- A recriação com id BIGINT PRIMARY KEY é feita pela task create_flights_table da DAG
-- (sql/create_table_flights.sql).
