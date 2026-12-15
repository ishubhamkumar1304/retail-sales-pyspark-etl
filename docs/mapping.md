# Source-to-target mapping

| Source | Target | Rule |
|---|---|---|
| orders.order_id | accepted.order_id | Trim, require a value, reject all rows sharing a duplicate ID |
| orders.product_id | accepted.product_id | Trim and match a product catalog record |
| products.category | accepted.category | Join on product_id. Invalid or duplicate catalog keys fail the batch |
| orders.order_date | accepted.sale_date | Require YYYY-MM-DD and a valid calendar date |
| orders.quantity | accepted.units | Require an integer greater than zero |
| orders.unit_price | accepted.price | Require a positive decimal with no more than two fractional digits |
| accepted.units × accepted.price | accepted.revenue | Calculate in decimal arithmetic |
| accepted.sale_date, category | daily_sales | Group by date and category, count orders and sum revenue |

Rejection priority is missing order ID, duplicate ID, invalid date, invalid quantity, invalid price, then unknown product. Each rejected row carries one primary reason so counts can be summed without double counting.
