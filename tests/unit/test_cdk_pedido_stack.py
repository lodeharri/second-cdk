import aws_cdk as core
import aws_cdk.assertions as assertions

from cdk_pedido.cdk_pedido_stack import CdkPedidoStack

# example tests. To run these tests, uncomment this file along with the example
# resource in cdk_pedido/cdk_pedido_stack.py
def test_sqs_queue_created():
    app = core.App()
    stack = CdkPedidoStack(app, "cdk-pedido")
    template = assertions.Template.from_stack(stack)

#     template.has_resource_properties("AWS::SQS::Queue", {
#         "VisibilityTimeout": 300
#     })
