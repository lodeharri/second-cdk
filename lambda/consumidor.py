import os, json, boto3
dynamodb = boto3.resource('dynamodb')

def handler(event, context):
    # EventBridge envía el dato dentro de 'detail'
    pedido_data = event['detail']
    tabla = dynamodb.Table(os.environ['TABLE_NAME'])
    
    tabla.put_item(Item={
        'id_pedido': pedido_data['id'],
        'cliente': pedido_data['cliente'],
        'monto': pedido_data['monto']
    })
    
    print(f"Pedido {pedido_data['id']} procesado con éxito.")