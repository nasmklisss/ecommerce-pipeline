-- MySQL Initialization Script
-- Creates tables for analytics and aggregated data

USE ecommerce_analytics;

-- Table: Event Summary (aggregated by time window)
CREATE TABLE IF NOT EXISTS event_summary (
    id INT AUTO_INCREMENT PRIMARY KEY,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    event_count INT NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_window_start (window_start),
    INDEX idx_event_type (event_type),
    INDEX idx_window_type (window_start, event_type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Table: Revenue Metrics (aggregated revenue data)
CREATE TABLE IF NOT EXISTS revenue_metrics (
    id INT AUTO_INCREMENT PRIMARY KEY,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    total_revenue DECIMAL(12, 2) NOT NULL DEFAULT 0.00,
    purchase_count INT NOT NULL DEFAULT 0,
    avg_order_value DECIMAL(10, 2) NOT NULL DEFAULT 0.00,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_window_start (window_start),
    UNIQUE KEY unique_window (window_start, window_end)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Table: Top Products (most viewed products)
CREATE TABLE IF NOT EXISTS top_products (
    id INT AUTO_INCREMENT PRIMARY KEY,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    product_name VARCHAR(255) NOT NULL,
    category VARCHAR(100),
    view_count INT NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_window_start (window_start),
    INDEX idx_product_name (product_name),
    INDEX idx_view_count (view_count DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Table: Active Users (unique users per time window)
CREATE TABLE IF NOT EXISTS active_users (
    id INT AUTO_INCREMENT PRIMARY KEY,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    active_users INT NOT NULL DEFAULT 0,
    active_sessions INT NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_window_start (window_start),
    UNIQUE KEY unique_window (window_start, window_end)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Table: Product Analytics (product-level metrics)
CREATE TABLE IF NOT EXISTS product_analytics (
    id INT AUTO_INCREMENT PRIMARY KEY,
    product_id VARCHAR(50) NOT NULL,
    product_name VARCHAR(255) NOT NULL,
    category VARCHAR(100),
    total_views INT NOT NULL DEFAULT 0,
    total_adds_to_cart INT NOT NULL DEFAULT 0,
    total_purchases INT NOT NULL DEFAULT 0,
    total_revenue DECIMAL(12, 2) NOT NULL DEFAULT 0.00,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY unique_product (product_id),
    INDEX idx_product_name (product_name),
    INDEX idx_category (category)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Table: User Analytics (user-level metrics)
CREATE TABLE IF NOT EXISTS user_analytics (
    id INT AUTO_INCREMENT PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    total_events INT NOT NULL DEFAULT 0,
    total_page_views INT NOT NULL DEFAULT 0,
    total_purchases INT NOT NULL DEFAULT 0,
    total_spent DECIMAL(12, 2) NOT NULL DEFAULT 0.00,
    last_activity DATETIME,
    first_seen DATETIME,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY unique_user (user_id),
    INDEX idx_last_activity (last_activity),
    INDEX idx_total_spent (total_spent DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Table: Hourly Stats (hourly aggregations)
CREATE TABLE IF NOT EXISTS hourly_stats (
    id INT AUTO_INCREMENT PRIMARY KEY,
    stat_date DATE NOT NULL,
    stat_hour INT NOT NULL,
    total_events INT NOT NULL DEFAULT 0,
    total_page_views INT NOT NULL DEFAULT 0,
    total_purchases INT NOT NULL DEFAULT 0,
    total_revenue DECIMAL(12, 2) NOT NULL DEFAULT 0.00,
    unique_users INT NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY unique_hour (stat_date, stat_hour),
    INDEX idx_stat_date (stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Create a summary view for easy querying
CREATE OR REPLACE VIEW daily_summary AS
SELECT 
    stat_date,
    SUM(total_events) as daily_events,
    SUM(total_page_views) as daily_page_views,
    SUM(total_purchases) as daily_purchases,
    SUM(total_revenue) as daily_revenue,
    MAX(unique_users) as peak_users
FROM hourly_stats
GROUP BY stat_date
ORDER BY stat_date DESC;

-- Grant privileges to ecommerce_user
GRANT ALL PRIVILEGES ON ecommerce_analytics.* TO 'ecommerce_user'@'%';
FLUSH PRIVILEGES;

SELECT '✓ MySQL initialized successfully' as status;
SELECT '✓ Created 7 analytics tables' as status;
SELECT '✓ Created indexes for performance' as status;
SELECT '✓ Created daily_summary view' as status;
