# IDS706_DE_airflow


### The fake data was created by GenAI

What does the .py script do:

1. Fetches sales transactions and customer data
2. Merges the datasets
3. Loads data into PostgreSQL
4. Cleans up intermediate files

## Pipeline Flow

![graph](image/graph.png)
![execute](image/execute.png)

## Datasets Summary (This is a fake dataset created by AI)

### Sales Data (`sales.csv`)
- 100 transaction records
- Fields: transaction_id, customer_id, product_category, amount, quantity, transaction_date, payment_method

### Customer Data (`customers.csv`)
- 100 customer records  
- Fields: customer_id, firstname, lastname, email, phone, city, country

——————————————
——————————————

## Prerequisites

We need to:
- Have a seperate folder for this project
- Have the docker running

## Running the Pipeline

1. Create a .py file under the folder "DAG" 
2. Load the libraries
3. In Airflow UI, find the DAG: (`ecommerce_pipeline` in mine)
4. trigger the DAG while audit the py file, you can see the nodes showing up while add @task in the py file.  
5. Click on the DAG name to view execution progress
6. We can monitor tasks in Graph View

## Results
This project also load the db to postgres for sql query (In the merge step), which alow us to do much more. At the end of the task , the data folder is cleaned and extra (intermediate) csv files will be deleted.

## New pipline with transformations and analysis
We can perform these by adding @task to our py file:

![graph](image/graph2.png)
![execute](image/execute2.png)

**NOTE**

Multiple .py file can exist at the same time to get different DAG:

![example](image/example.png)
