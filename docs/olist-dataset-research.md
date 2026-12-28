# Olist Dataset Research

## 1. Dataset Introduction

The Olist Brazilian E-Commerce Dataset is a publicly available dataset containing information about e-commerce orders, products, sellers, customers, payments, and delivery operations.

**Dataset Source:** https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

## 2. Important Dataset Files

| File Name | Description |
|---|---|
| orders | Order and delivery information |
| order_items | Product, seller, price and freight details |
| products | Product information |
| sellers | Seller information |
| customers | Customer information |
| order_reviews | Customer reviews |
| geolocation | Geographic information |
| order_payments | Payment details |

## 3. Project Applications

The dataset will be explored for:

- Delivery Delay Prediction
- Seller Performance Analysis
- Logistics Performance Analysis
- Order Trend Analysis
- Customer Review Analysis

## 4. Important Columns

- order_id: Unique order identifier
- order_status: Order status
- order_purchase_timestamp: Purchase date and time
- order_approved_at: Order approval timestamp
- order_estimated_delivery_date: Estimated delivery date
- order_delivered_customer_date: Actual delivery date
- seller_id: Unique seller identifier
- product_id: Unique product identifier
- price: Product price
- freight_value: Shipping cost

## 5. Dataset Relationships

The orders table can be connected with order_items using order_id.

The order_items table contains product_id and seller_id, which connect with the products and sellers tables respectively.

These relationships will help prepare an integrated dataset for logistics analysis.

## 6. Proposed Machine Learning Application

The dataset will be explored to develop a delivery delay classification model. The model will estimate delivery delay risk using information available at order approval time.

Actual delivery timestamps will be used to create the target variable and will not be used as prediction inputs.

## 7. Dataset Limitations

- The dataset contains historical records, not live tracking information.
- Actual warehouse inventory levels are not available.
- The data represents a Brazilian e-commerce environment.
- Missing values and data quality issues must be checked.

## 8. Next Steps

- Perform Exploratory Data Analysis.
- Identify missing values and duplicates.
- Validate table relationships.
- Prepare an integrated dataset.
- Identify suitable prediction features.
