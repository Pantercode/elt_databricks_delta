-- Consultas para um AI/BI Dashboard (Databricks SQL) sobre o catálogo bikes_lakehouse.
-- Em cada dataset do dashboard, selecione o catálogo bikes_lakehouse.

-- 1. KPIs diários + clima
SELECT date, rides, active_stations, avg_duration_min, member_share, ebike_share, avg_temp_c, precip_mm
FROM gold.daily_kpis
ORDER BY date;

-- 2. Efeito da chuva por hora do dia (dias úteis)
SELECT hour_of_day,
       avg(CASE WHEN is_raining THEN rides END)     AS rides_com_chuva,
       avg(CASE WHEN NOT is_raining THEN rides END) AS rides_sem_chuva
FROM gold.hourly_weather_demand
WHERE NOT is_weekend
GROUP BY hour_of_day
ORDER BY hour_of_day;

-- 3. Demanda por faixa de temperatura
SELECT temp_band, round(avg(rides), 0) AS avg_rides_por_hora, count(*) AS horas
FROM gold.hourly_weather_demand
GROUP BY temp_band
ORDER BY min(temperature_c);

-- 4. Estado ao vivo da rede
SELECT availability_status, count(*) AS estacoes, sum(num_bikes_available) AS bikes
FROM gold.station_availability_latest
GROUP BY availability_status;

-- 5. Lista de rebalanceamento (mapa: lat/lon, cor = risk)
SELECT station_name, risk, num_bikes_available, capacity, projected_bikes, suggested_move, priority_score, lat, lon
FROM gold.rebalancing_recommendations
WHERE risk <> 'OK'
ORDER BY priority_score DESC;

-- 6. Rotas mais populares
SELECT start_station_name, end_station_name, rides, avg_duration_min, member_share
FROM gold.top_routes
ORDER BY rides DESC
LIMIT 20;

-- 7. Estações que mais "sangram" bikes no pico da manhã (dias úteis)
SELECT f.station_id, a.station_name,
       round(avg(f.net_flow), 2) AS avg_net_flow_7_10h
FROM gold.station_hourly_flow f
JOIN ml.station_attributes a USING (station_id)
WHERE hour(f.hour_ts) BETWEEN 7 AND 10 AND dayofweek(f.hour_ts) BETWEEN 2 AND 6
GROUP BY ALL
ORDER BY avg_net_flow_7_10h
LIMIT 20;
