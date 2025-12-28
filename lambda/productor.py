import os, json, boto3
events_client = boto3.client('events')

def handler(event, context):
    body = json.loads(event['body'])
    
    # Enviar evento al Bus personalizado
    response = events_client.put_events(
        Entries=[{
            'Source': 'mi.app.pedidos',
            'DetailType': 'NuevoPedido',
            'Detail': json.dumps(body),
            'EventBusName': os.environ['EVENT_BUS_NAME']
        }]
    )
    
    return {
        'statusCode': 200,
        'body': json.dumps({'mensaje': 'Evento enviado al bus', 'id_evento': response['Entries'][0]['EventId']})
    }