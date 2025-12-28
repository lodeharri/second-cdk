import boto3, os, json

s3 = boto3.client('s3')

def handler(event, context):
    
    detail = event.get('detail')
    detail_pago = detail.get('pago', {})

    s3.put_object(
        Bucket=os.environ['BUCKET_NAME'],
        Key=f"pagos/{detail_pago['id_pago']}.json",
        Body=json.dumps(detail_pago)
    )

    print(f"Pago {detail_pago['id_pago']} registrado con éxito.")