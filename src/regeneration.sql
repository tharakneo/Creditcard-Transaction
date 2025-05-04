-- Drop & recreate the database
drop database if exists transactions31;
create database transactions31;
use transactions31;

-- Table: transactions
create table transactions (
  transaction_id         longtext,
  card_id                longtext,
  merchant_name          longtext,
  `timestamp`            longtext,
  amount                 longtext,
  location               longtext,
  transaction_type       longtext,
  related_transaction_id longtext,
  status                 longtext
);

-- Table: cards (card_id first, customer_id second)
create table cards (
  card_id         longtext,
  customer_id     longtext,
  card_type_id    longtext,
  card_number     longtext,
  expiration_date longtext,
  credit_limit    longtext,
  current_balance longtext,
  issue_date      longtext
);

-- Table: customers
create table customers (
  customer_id   longtext,
  name          longtext,
  phone_number  longtext,
  address       longtext,
  email         longtext,
  credit_score  longtext,
  annual_income longtext
);

-- Table: credit_card_types
create table credit_card_types (
  card_type_id     int primary key,
  name             varchar(50),
  credit_score_min int,
  credit_score_max int,
  credit_limit_min float,
  credit_limit_max float,
  annual_fee       float,
  rewards_rate     float
);

-- Load data from CSVs
load data local infile '/Users/tharakneo/project-4/data/dataset_31/transactions.csv'
into table transactions
fields terminated by ',' enclosed by '"' lines terminated by '\n'
ignore 1 rows;

load data local infile '/Users/tharakneo/project-4/data/dataset_31/cards.csv'
into table cards
fields terminated by ',' enclosed by '"' lines terminated by '\n'
ignore 1 rows;

load data local infile '/Users/tharakneo/project-4/data/dataset_31/customers.csv'
into table customers
fields terminated by ',' enclosed by '"' lines terminated by '\n'
ignore 1 rows;

load data local infile '/Users/tharakneo/project-4/data/dataset_31/credit_card_types.csv'
into table credit_card_types
fields terminated by ',' enclosed by '"' lines terminated by '\n'
ignore 1 rows
(card_type_id, name, credit_score_min, credit_score_max, credit_limit_min, credit_limit_max, annual_fee, rewards_rate);
