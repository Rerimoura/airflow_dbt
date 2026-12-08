-- Migração única: impede que a tabela destinations repita linhas a cada execução da DAG.
-- Rode UMA vez no banco schiphol_db (DBeaver). Não apaga dados válidos.

-- 1) remove repetidos, mantendo a linha de menor id
DELETE FROM destinations a
USING destinations b
WHERE a.id > b.id
  AND a.iata = b.iata
  AND a.name = b.name
  AND a.country IS NOT DISTINCT FROM b.country
  AND a.city IS NOT DISTINCT FROM b.city;

-- 2) cria a restrição de unicidade usada pelo ON CONFLICT da DAG
ALTER TABLE destinations
    ADD CONSTRAINT destinations_unique UNIQUE (iata, name, country, city);
