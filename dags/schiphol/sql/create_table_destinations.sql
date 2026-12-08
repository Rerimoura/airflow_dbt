CREATE TABLE IF NOT EXISTS destinations (
    id      SERIAL PRIMARY KEY,
    name    TEXT NOT NULL,
    country TEXT,
    city    TEXT,
    iata    VARCHAR(8),
    CHECK (iata = UPPER(iata)),
    -- impede repetição a cada execução da DAG (destinos sem IATA ficam diferenciados por nome/país/cidade)
    CONSTRAINT destinations_unique UNIQUE (iata, name, country, city)
);
