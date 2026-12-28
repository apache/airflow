def validate_customer(customer):
    if not customer.get("customer_id"):
        return False
    return True


customer = {"customer_id": 101}
print(validate_customer(customer))