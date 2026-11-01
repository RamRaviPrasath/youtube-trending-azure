CREATE DATABASE yt_gold COLLATE Latin1_General_100_BIN2_UTF8;
GO

CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<REPLACE_WITH_STRONG_PASSWORD>';

CREATE DATABASE SCOPED CREDENTIAL cred_synapse_mi
WITH IDENTITY = 'Managed Identity';

CREATE EXTERNAL DATA SOURCE ds_gold
WITH (
    LOCATION   = 'https://yttrendinglake.dfs.core.windows.net/gold',
    CREDENTIAL = cred_synapse_mi
);

CREATE VIEW dbo.dim_country AS
SELECT * FROM OPENROWSET(BULK 'dim_country', DATA_SOURCE = 'ds_gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.dim_category AS
SELECT * FROM OPENROWSET(BULK 'dim_category', DATA_SOURCE = 'ds_gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.dim_channel AS
SELECT * FROM OPENROWSET(BULK 'dim_channel', DATA_SOURCE = 'ds_gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.dim_video AS
SELECT * FROM OPENROWSET(BULK 'dim_video', DATA_SOURCE = 'ds_gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.dim_date AS
SELECT * FROM OPENROWSET(BULK 'dim_date', DATA_SOURCE = 'ds_gold', FORMAT = 'DELTA') AS r;
GO
CREATE VIEW dbo.fact_trending_daily AS
SELECT * FROM OPENROWSET(BULK 'fact_trending_daily', DATA_SOURCE = 'ds_gold', FORMAT = 'DELTA') AS r;
GO