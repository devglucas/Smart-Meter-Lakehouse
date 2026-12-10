-- Views no Unity Catalog sobre as tabelas Delta do Volume, para navegar pelo Catalog Explorer.
-- Rodar no SQL Editor do Databricks depois do job medalhao.

CREATE OR REPLACE VIEW workspace.energia.consumo_diario
  COMMENT 'Consumo diário por medidor (kWh)'
  AS SELECT * FROM delta.`/Volumes/workspace/energia/lakehouse/lake/gold/consumo_diario`;

CREATE OR REPLACE VIEW workspace.energia.balanco_alimentador
  COMMENT 'Energia injetada x medida por alimentador e dia, com a perda'
  AS SELECT * FROM delta.`/Volumes/workspace/energia/lakehouse/lake/gold/balanco_alimentador`;

CREATE OR REPLACE VIEW workspace.energia.faturamento_mensal
  COMMENT 'Faturamento mensal por classe de consumidor'
  AS SELECT * FROM delta.`/Volumes/workspace/energia/lakehouse/lake/gold/faturamento_mensal`;

CREATE OR REPLACE VIEW workspace.energia.interrupcoes
  COMMENT 'Interrupções detectadas, com duração e clientes afetados'
  AS SELECT * FROM delta.`/Volumes/workspace/energia/lakehouse/lake/gold/interrupcoes`;

CREATE OR REPLACE VIEW workspace.energia.perfil_horario
  COMMENT 'Consumo médio por hora do dia e classe'
  AS SELECT * FROM delta.`/Volumes/workspace/energia/lakehouse/lake/gold/perfil_horario`;

CREATE OR REPLACE VIEW workspace.energia.suspeitas
  COMMENT 'Medidores com queda suspeita de consumo (possível fraude)'
  AS SELECT * FROM delta.`/Volumes/workspace/energia/lakehouse/lake/gold/suspeitas`;

CREATE OR REPLACE VIEW workspace.energia.silver_leituras
  COMMENT 'Leituras válidas, com o registrador corrigido'
  AS SELECT * FROM delta.`/Volumes/workspace/energia/lakehouse/lake/silver/leituras`;

CREATE OR REPLACE VIEW workspace.energia.silver_medidores
  COMMENT 'Cadastro de medidores'
  AS SELECT * FROM delta.`/Volumes/workspace/energia/lakehouse/lake/silver/medidores`;

CREATE OR REPLACE VIEW workspace.energia.silver_quarentena
  COMMENT 'Leituras rejeitadas, com o motivo'
  AS SELECT * FROM delta.`/Volumes/workspace/energia/lakehouse/lake/silver/quarentena`;
