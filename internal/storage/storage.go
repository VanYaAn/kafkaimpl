package storage

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"wb/internal/models"

	_ "github.com/jackc/pgx/v5/stdlib"
)

type StoragePostgresql struct {
	Database *sql.DB
}

func New(ctx context.Context, port string, username string, host string, DBname string, password string) *StoragePostgresql {
	// dsn := fmt.Sprintf("postgres://postgres:%s@%s:%s/%s", password, host, port, DBname)

	dsn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", username, password, host, port, DBname)

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatalf("DB connection is failed:%v", err)
		return nil
	}
	err = db.Ping()
	if err != nil {
		log.Println("bad connection:%v", err)
		return nil

	}

	return &StoragePostgresql{Database: db}
}

func (db *StoragePostgresql) GetOrderByID(ctx context.Context, orderID string) (models.Order, error) {
	var order models.Order

	// Запрос для получения основной информации о заказе, доставке и оплате
	query := `
        SELECT
            o.order_uid, o.track_number, o.entry, o.locale, o.internal_signature, o.customer_id, o.delivery_service, o.shardkey, o.sm_id, o.date_created, o.oof_shard,
            d.name, d.phone, d.zip, d.city, d.address, d.region, d.email,
            p.transaction, p.request_id, p.currency, p.provider, p.amount, p.payment_dt, p.bank, p.delivery_cost, p.goods_total, p.custom_fee
        FROM orders o
        LEFT JOIN deliveries d ON o.order_uid = d.order_uid
        LEFT JOIN payments p ON o.order_uid = p.order_uid
        WHERE o.order_uid = $1
    `

	row := db.Database.QueryRowContext(ctx, query, orderID)
	err := row.Scan(
		&order.OrderUID, &order.TrackNumber, &order.Entry, &order.Locale, &order.InternalSignature, &order.CustomerID, &order.DeliveryService, &order.Shardkey, &order.SmID, &order.DateCreated, &order.OofShard,
		&order.Delivery.Name, &order.Delivery.Phone, &order.Delivery.Zip, &order.Delivery.City, &order.Delivery.Address, &order.Delivery.Region, &order.Delivery.Email,
		&order.Payment.Transaction, &order.Payment.RequestID, &order.Payment.Currency, &order.Payment.Provider, &order.Payment.Amount, &order.Payment.PaymentDT, &order.Payment.Bank, &order.Payment.DeliveryCost, &order.Payment.GoodsTotal, &order.Payment.CustomFee,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return models.Order{}, fmt.Errorf("order with id %s not found", orderID)
		}
		return models.Order{}, fmt.Errorf("error scanning order: %w", err)
	}

	// Запрос для получения списка товаров
	itemsQuery := `
		SELECT
			chrt_id, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status
		FROM items
		WHERE order_uid = $1
	`
	rows, err := db.Database.QueryContext(ctx, itemsQuery, orderID)
	if err != nil {
		return order, fmt.Errorf("error getting items for order %s: %w", orderID, err)
	}
	defer rows.Close()

	var items []models.Item
	for rows.Next() {
		var item models.Item
		if err := rows.Scan(
			&item.ChrtID, &item.TrackNumber, &item.Price, &item.Rid, &item.Name, &item.Sale, &item.Size, &item.TotalPrice, &item.NmID, &item.Brand, &item.Status,
		); err != nil {
			return order, fmt.Errorf("error scanning item: %w", err)
		}
		items = append(items, item)
	}
	order.Items = items

	if err = rows.Err(); err != nil {
		return order, fmt.Errorf("rows error: %w", err)
	}

	return order, nil
}

// GetOrderAll возвращает все заказы в базе данных.
// Эта реализация загружает все данные, что может быть неэффективно для больших баз.
func (db *StoragePostgresql) GetOrderAll(ctx context.Context) ([]models.Order, error) {
	var orders []models.Order
	rows, err := db.Database.QueryContext(ctx, "SELECT order_uid FROM orders")
	if err != nil {
		return nil, fmt.Errorf("error getting all order UIDs: %w", err)
	}
	defer rows.Close()

	var orderUIDs []string
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return nil, fmt.Errorf("error scanning order uid: %w", err)
		}
		orderUIDs = append(orderUIDs, uid)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("rows error: %w", err)
	}

	for _, uid := range orderUIDs {
		order, err := db.GetOrderByID(ctx, uid)
		if err != nil {
			log.Printf("Error getting order %s: %v", uid, err)
			continue
		}
		orders = append(orders, order)
	}

	return orders, nil
}

// DeleteOrder удаляет заказ по его ID.
func (db *StoragePostgresql) DeleteOrder(ctx context.Context, orderID string) error {
	result, err := db.Database.ExecContext(ctx, "DELETE FROM orders WHERE order_uid = $1", orderID)
	if err != nil {
		return fmt.Errorf("error deleting order %s: %w", orderID, err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("error getting rows affected for delete: %w", err)
	}
	if rowsAffected == 0 {
		return fmt.Errorf("order with id %s not found", orderID)
	}
	return nil
}

// PutOrder добавляет новый заказ в базу данных.
func (db *StoragePostgresql) PutOrder(ctx context.Context, order models.Order) error {
	tx, err := db.Database.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("error beginning transaction: %w", err)
	}
	defer tx.Rollback() // Rollback is called if the transaction is not committed.

	// 1. Вставка в таблицу orders
	_, err = tx.ExecContext(ctx, `
		INSERT INTO orders (order_uid, track_number, entry, locale, internal_signature, customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`, order.OrderUID, order.TrackNumber, order.Entry, order.Locale, order.InternalSignature, order.CustomerID, order.DeliveryService, order.Shardkey, order.SmID, order.DateCreated, order.OofShard)
	if err != nil {
		return fmt.Errorf("error inserting into orders: %w", err)
	}

	// 2. Вставка в таблицу deliveries
	_, err = tx.ExecContext(ctx, `
		INSERT INTO deliveries (order_uid, name, phone, zip, city, address, region, email)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, order.OrderUID, order.Delivery.Name, order.Delivery.Phone, order.Delivery.Zip, order.Delivery.City, order.Delivery.Address, order.Delivery.Region, order.Delivery.Email)
	if err != nil {
		return fmt.Errorf("error inserting into deliveries: %w", err)
	}

	// 3. Вставка в таблицу payments
	_, err = tx.ExecContext(ctx, `
		INSERT INTO payments (order_uid, transaction, request_id, currency, provider, amount, payment_dt, bank, delivery_cost, goods_total, custom_fee)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`, order.OrderUID, order.Payment.Transaction, order.Payment.RequestID, order.Payment.Currency, order.Payment.Provider, order.Payment.Amount, order.Payment.PaymentDT, order.Payment.Bank, order.Payment.DeliveryCost, order.Payment.GoodsTotal, order.Payment.CustomFee)
	if err != nil {
		return fmt.Errorf("error inserting into payments: %w", err)
	}

	// 4. Вставка в таблицу items (может быть несколько)
	for _, item := range order.Items {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO items (order_uid, chrt_id, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		`, order.OrderUID, item.ChrtID, item.TrackNumber, item.Price, item.Rid, item.Name, item.Sale, item.Size, item.TotalPrice, item.NmID, item.Brand, item.Status)
		if err != nil {
			return fmt.Errorf("error inserting into items: %w", err)
		}
	}

	return tx.Commit()
}
