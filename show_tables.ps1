# Show PostgreSQL analytics tables for a live project demo.

$ErrorActionPreference = "Stop"

Write-Host "Checking Docker engine..."
docker info *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Docker engine is not running. Open Docker Desktop and wait until it says it is running, then run .\show_tables.ps1 again."
}

Write-Host "Showing PostgreSQL analytics table counts..."
docker exec clickstream-postgres psql -U postgres -d clickstream -c "SELECT 'active_users' AS table_name, COUNT(*) FROM active_users UNION ALL SELECT 'top_products', COUNT(*) FROM top_products UNION ALL SELECT 'conversion_rates', COUNT(*) FROM conversion_rates;"

Write-Host ""
Write-Host "Recent active_users rows (IST)..."
docker exec clickstream-postgres psql -U postgres -d clickstream -c "SELECT window_start + INTERVAL '5 hours 30 minutes' AS window_start_ist, window_end + INTERVAL '5 hours 30 minutes' AS window_end_ist, active_users FROM active_users ORDER BY window_start DESC LIMIT 5;"

Write-Host ""
Write-Host "Recent top_products rows (IST)..."
docker exec clickstream-postgres psql -U postgres -d clickstream -c "SELECT window_start + INTERVAL '5 hours 30 minutes' AS window_start_ist, window_end + INTERVAL '5 hours 30 minutes' AS window_end_ist, product_id, views FROM top_products ORDER BY window_start DESC, views DESC LIMIT 5;"

Write-Host ""
Write-Host "Recent conversion_rates rows (IST)..."
docker exec clickstream-postgres psql -U postgres -d clickstream -c "SELECT window_start + INTERVAL '5 hours 30 minutes' AS window_start_ist, window_end + INTERVAL '5 hours 30 minutes' AS window_end_ist, conversion_rate, page_view, add_to_cart, purchase, search FROM conversion_rates ORDER BY window_start DESC LIMIT 5;"
