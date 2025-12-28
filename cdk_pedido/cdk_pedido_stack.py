import aws_cdk as cdk
from aws_cdk import (
    Stack,
    aws_lambda as _lambda,
    aws_apigateway as apigw,
    aws_events as events,
    aws_events_targets as targets,
    aws_dynamodb as ddb,
    aws_s3 as s3,
    aws_sqs as sqs,
    aws_iam as iam,
    aws_kinesisfirehose as firehose,
    RemovalPolicy
)
from constructs import Construct

class CdkPedidoStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        env_name = self.node.try_get_context("env") or "dev"
        config = self.node.try_get_context(env_name)

        policy = RemovalPolicy.DESTROY if config["removal_policy"] == "destroy" else RemovalPolicy.RETAIN

        #CONFIGURACIÓN DE LA DLQ (Seguridad)
        # Si la Lambda falla al procesar el pedido, el evento termina aquí.
        cola_errores = sqs.Queue(self, "PedidoDLQ",
            retention_period=cdk.Duration.days(14) # Guardamos el error por 14 días
        )

        #CONFIGURACIÓN DE KINESIS FIREHOSE (Archivado)
        # Creamos el Bucket donde se guardará el histórico (Data Lake)
        bucket_historico = s3.Bucket(self, "HistoricoPedidosBucket",
            removal_policy=policy,
            auto_delete_objects=True
        )

        if config['depoly_firehose']:
        # Creamos el Flujo de Entrega (Delivery Stream) de Firehose
            flujo_entrega = firehose.CfnDeliveryStream(self, "FlujoArchivado",
                delivery_stream_type="DirectPut",
                s3_destination_configuration=firehose.CfnDeliveryStream.S3DestinationConfigurationProperty(
                    bucket_arn=bucket_historico.bucket_arn,
                    buffering_hints=firehose.CfnDeliveryStream.BufferingHintsProperty(
                        interval_in_seconds=60, # Espera 1 minuto antes de guardar en S3
                        size_in_m_bs=5        # o hasta tener 5 MB de datos
                    ),
                    role_arn=self._crear_rol_firehose(bucket_historico).role_arn
                )
            )

        # Base de Datos
        tabla_pedidos = ddb.Table(self, "TablaPedidios",
            partition_key=ddb.Attribute(name="id_pedido", type=ddb.AttributeType.STRING),
            removal_policy=policy
        )

        bucket = s3.Bucket(self, "PedidoBucket",
            removal_policy=policy,
            auto_delete_objects=True
        )

        # EventBridge (El Bus Central)
        bus_comercial = events.EventBus(self, "BusComercial",
            event_bus_name="BusCentralPedidos"
        )

        # Lambda A: Productor (Ingesta)
        productor_lambda = _lambda.Function(self, "ProductorLambda",
            runtime=_lambda.Runtime.PYTHON_3_9,
            handler="productor.handler",
            code=_lambda.Code.from_asset("lambda"),
            log_retention=cdk.aws_logs.RetentionDays.ONE_WEEK,
            environment={
                "EVENT_BUS_NAME": bus_comercial.event_bus_name
            }
        )

        # Lambda B: Consumidor (Procesador)
        consumidor_lambda = _lambda.Function(self, "ConsumidorLambda",
            runtime=_lambda.Runtime.PYTHON_3_9,
            handler="consumidor.handler",
            code=_lambda.Code.from_asset("lambda"),
            log_retention=cdk.aws_logs.RetentionDays.ONE_WEEK,
            environment={
                "TABLE_NAME": tabla_pedidos.table_name
            }
        )

        pagos_lambda = _lambda.Function(self, "PagosLambda",
            runtime=_lambda.Runtime.PYTHON_3_9,
            handler="pago.handler",
            code=_lambda.Code.from_asset("lambda"),
            log_retention=cdk.aws_logs.RetentionDays.ONE_WEEK,
            environment={
                "BUCKET_NAME": bucket.bucket_name
            }
        )

        # PERMISOS (Crucial en empresas grandes)
        bus_comercial.grant_put_events_to(productor_lambda)
        tabla_pedidos.grant_write_data(consumidor_lambda)
        bucket.grant_put(pagos_lambda)

        # REGLA DE EVENTBRIDGE: Conecta el Bus con la Lambda B
        # Solo eventos con fuente "mi.app.pedidos" irán a esta Lambda
        regla_procesamiento = events.Rule(self, "ReglaProcesamiento",
            event_bus=bus_comercial,
            event_pattern=events.EventPattern(
                source=["mi.app.pedidos"],
                detail_type=["NuevoPedido"]
            )
        )
        
        # REGLA A: Procesamiento con DLQ
        # Si la Lambda falla, EventBridge envía el evento a la DLQ
        regla_procesamiento.add_target(targets.LambdaFunction(consumidor_lambda,
            dead_letter_queue=cola_errores,
            max_event_age=cdk.Duration.hours(2), # Intentar por 2 horas
            retry_attempts=2                     # Reintentar 2 veces antes de rendirse
        ))
        regla_procesamiento.add_target(targets.LambdaFunction(pagos_lambda))

        if config['depoly_firehose']:
            # REGLA B: Archivador (Todo lo que entre al bus se guarda en S3)
            # No importa el tipo de evento, queremos una copia de TODO.
            events.Rule(self, "ReglaArchivado",
                event_bus=bus_comercial,
                event_pattern=events.EventPattern(source=["mi.app.pedidos"]),
                targets=[targets.KinesisFirehoseStream(flujo_entrega)]
            )

        # API Gateway (Expone la Lambda A)
        apigw.LambdaRestApi(self, "ApiPedidos", handler=productor_lambda)



    def _crear_rol_firehose(self, bucket):
        """Función auxiliar para dar permisos a Firehose de escribir en S3"""
        rol = iam.Role(self, "FirehoseS3Role",
            assumed_by=iam.ServicePrincipal("firehose.amazonaws.com")
        )
        bucket.grant_read_write(rol)
        return rol