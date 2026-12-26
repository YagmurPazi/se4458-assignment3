# SE 4458 – Assignment 3: Serverless Order Processing with AWS Workflows

An event-driven, serverless order processing system on AWS. Uploading an order file to S3 starts an
AWS Step Functions workflow (through Amazon EventBridge). The workflow validates the order, checks the
customer and the products, calculates the total, reserves stock, takes a simulated payment, confirms or
rejects the order, updates inventory and notifies the customer. A second workflow, started by
EventBridge Scheduler, writes a summary report of processed orders to S3.

- **Demo video:** _link will be added here_ (YouTube unlisted / Google Drive – not stored in this repository)
- **Region:** `eu-north-1` (Stockholm) · **Infrastructure as code:** AWS SAM ([`template.yaml`](template.yaml))
- **Test results:** [`tests/test-results.md`](tests/test-results.md) – 13 / 13 scenarios passed on the deployed system

## Contents

1. [Application Overview](#1-application-overview)
2. [System Architecture](#2-system-architecture)
3. [Workflow Descriptions](#3-workflow-descriptions)
4. [Database Design and Selection](#4-database-design-and-selection)
5. [Business Assumptions and Design Decisions](#5-business-assumptions-and-design-decisions)
6. [Error Handling and Monitoring](#6-error-handling-and-monitoring)
7. [Deployment and Configuration Instructions](#7-deployment-and-configuration-instructions)
8. [Test Scenarios and Results](#8-test-scenarios-and-results)
9. [Architecture and Scalability Questions](#9-architecture-and-scalability-questions)
10. [Cost Analysis](#10-cost-analysis)
11. [Known Limitations](#11-known-limitations)
12. [Repository Structure](#12-repository-structure)

---

## 1. Application Overview

| Requirement | How it is met |
|---|---|
| Order submitted as a JSON file in S3 | `s3://se4458-orders-<account>/incoming/<file>.json` |
| Workflow starts automatically | S3 → EventBridge rule `se4458-order-uploaded` → Step Functions `se4458-order-processing` |
| Validate order, check customer and products | `validate-order`, then a **Parallel** state: `check-customer` ‖ **Map** over items → `check-product` |
| Total with discount and delivery charge | `calculate-total`: 10 % discount when subtotal > $500, +$15 for EXPRESS |
| Payment (simulated), retry temporary failures | `process-payment` + Retry on `TransientPaymentError` |
| Confirm or reject, update inventory | `commit-order` (one DynamoDB transaction) or `reject-order` |
| Customer notification (simulated) | `send-notification` (structured CloudWatch log + status on the order) |
| No duplicate payment / stock deduction | `register-order` idempotency gate on `orderId` + idempotent payment and stock steps |
| Historical amounts unchanged after price change | Unit prices are copied into the order (price snapshot) |
| Scheduled summary report in S3 | EventBridge Scheduler → Step Functions `se4458-reporting` → `s3://se4458-reports-<account>/reports/…` |
| Persistent data | Amazon DynamoDB (Customers, Products, Orders, Payments) |

**Technology:** Python 3.13 on arm64 Lambda (14 functions + a shared layer), Step Functions **Standard**
workflows written in Amazon States Language (JSONPath, JSONata in three states), DynamoDB on-demand,
S3, EventBridge, EventBridge Scheduler, SQS (dead-letter queue), CloudWatch Logs / Dashboard / Alarm,
AWS X-Ray.

**Technology choices**

| Choice | Why |
|---|---|
| Python 3.13 | The AWS SDK (`boto3`) is included in the Lambda runtime, and `Decimal` calculates money without rounding errors |
| arm64 | Lower price per GB-second than x86 on Lambda; the code is pure Python, so it needs no changes |
| AWS SAM | The whole system is one template: one command deploys it, and the workflows stay in separate JSON files |
| Region `eu-north-1` (Stockholm) | It is the home region of the AWS account; regional services are blocked in other regions |

The reasons for Standard workflows and DynamoDB are in [Section 9](#9-architecture-and-scalability-questions).

---

## 2. System Architecture

![Architecture diagram](docs/architecture.svg)

Drawn in Excalidraw; editable source: [`docs/architecture.excalidraw`](docs/architecture.excalidraw) (open it at excalidraw.com).

| Component | Name | Role |
|---|---|---|
| S3 bucket | `se4458-orders-<account>` | Incoming order files (`incoming/`). EventBridge notifications enabled, public access blocked, SSE |
| EventBridge rule | `se4458-order-uploaded` | Matches `Object Created` for this bucket and keys `incoming/*.json`; InputTransformer builds the workflow input; retry policy + DLQ |
| SQS queue | `se4458-eventbridge-dlq` | Events whose workflow could not be started after 24 h of retries |
| State machine | `se4458-order-processing` (Standard) | Orchestrates the order (Section 3.1) |
| Lambda functions | `se4458-<name>` × 13 | One business responsibility each (table below) |
| EventBridge Scheduler | `se4458-report-schedule` | `cron(0/5 * * * ? *)`, Europe/Istanbul, **DISABLED by default** |
| State machine | `se4458-reporting` (Standard) | Builds the report and stores it in S3 (Section 3.2) |
| Lambda function | `se4458-generate-report` | Reads finalised orders of the period from DynamoDB |
| S3 bucket | `se4458-reports-<account>` | Reports, `reports/YYYY/MM/DD/report-<time>.json` |
| DynamoDB | `se4458-Customers`, `-Products`, `-Orders` (+GSI), `-Payments` | Persistent data (Section 4) |
| CloudWatch | log groups (30 days), dashboard `se4458-order-processing`, alarm `se4458-technical-errors`, 2 saved Logs Insights queries | Monitoring (Section 6) |
| X-Ray | tracing on both workflows and all functions | Where time is spent (Section 6) |

**Event filtering and protection against recursive executions**

The assignment requires that the rule starts the workflow only for relevant events. Four layers do this:

1. **Event pattern.** The rule matches only `source: aws.s3`, `detail-type: Object Created`, the orders
   bucket by name, and object keys matching `incoming/*.json`
   ([`config/eventbridge-rule.json`](config/eventbridge-rule.json)). Deletions, other buckets, other folders
   and other file types never start an execution.
2. **Separate reports bucket.** The reporting workflow writes to `se4458-reports-<account>`, which the rule
   does not match, so writing a report can never start the order workflow.
3. **Nothing writes into `incoming/`.** No Lambda function or workflow step writes to the orders bucket
   (the functions only have read access to it), so processing an order cannot create a new order event.
4. **Idempotency gate.** If the same order arrives twice (a second upload, or EventBridge delivering an event
   twice, which it may do), `RegisterOrder` stops the second execution at `DuplicateIgnored` before any
   payment or stock change (T8).

**Lambda functions and their responsibilities**

| Function | Responsibility | Reads / writes |
|---|---|---|
| `load-order` | Read and parse the uploaded file; reject unreadable files | S3 (read) |
| `validate-order` | Structural validation (assumption A1); pure function | – |
| `register-order` | Idempotency gate: create the order as `PROCESSING` or report a duplicate | Orders |
| `check-customer` | Customer exists and is `ACTIVE` | Customers (read) |
| `check-product` | Price and availability of **one** item (Map iterator) | Products (read) |
| `calculate-total` | Subtotal, discount, delivery charge, total; pure function | – |
| `reserve-inventory` | Hold stock for all items in one transaction | Orders, Products |
| `process-payment` | Simulated, idempotent payment | Payments |
| `commit-order` | Confirm the order and deduct stock in one transaction | Orders, Products |
| `release-inventory` | Give reserved stock back (compensation) | Orders, Products |
| `refund-payment` | Refund a taken payment (compensation) | Payments |
| `reject-order` | Persist `REJECTED` with reason and failed step | Orders |
| `send-notification` | Simulated customer notification | Orders |
| `generate-report` | Summary of orders finalised in the reporting window | Orders GSI (read) |

Every function has only the DynamoDB actions it uses, on the tables it uses (`load-order` has S3 read access to the orders bucket), its own log group
with 30-day retention, and JSON structured logs. Shared code (error types, DynamoDB helpers, money, time
and business-rule constants) is in a Lambda layer: [`functions/shared/python/shared/`](functions/shared/python/shared/).

---

## 3. Workflow Descriptions

Each workflow below has a flow diagram and its complete JSON definition. To view a workflow in AWS, copy the JSON
and paste it into Step Functions → *Create state machine* → *Code*. The JSON is the same as the linked file in
`statemachines/`, except that the `${...}` placeholders, which SAM fills in at deployment, are replaced with example
names and the example account `123456789012`. To run it, replace these with your own resources or deploy the stack
([Section 7](#7-deployment-and-configuration-instructions)).

### 3.1 Order processing workflow – [`statemachines/order-processing.asl.json`](statemachines/order-processing.asl.json)

Input (built by the EventBridge InputTransformer):
`{"source": {"bucket": "...", "key": "incoming/T1_valid.json", "eventId": "...", "eventTime": "..."}}`

```mermaid
flowchart TD
    Start([S3 upload → EventBridge]) --> Initialize --> LoadOrder --> ValidateOrder --> IsOrderValid{IsOrderValid?}
    IsOrderValid -- yes --> RegisterOrder --> IsDuplicate{IsDuplicate?}
    IsDuplicate -- yes --> DuplicateIgnored([DuplicateIgnored: Succeed])
    IsDuplicate -- no --> CheckCustomer & CheckItems
    subgraph RunChecks [RunChecks: Parallel]
        CheckCustomer
        CheckItems[CheckItems: Map<br/>CheckProduct for each item]
    end
    CheckCustomer & CheckItems --> CanFulfill{CanFulfill?}
    CanFulfill -- yes --> CalculateTotal --> ReserveInventory --> ProcessPayment[ProcessPayment<br/>Retry ×3 on temporary failure] --> CommitOrder --> SendConfirmation[SendConfirmation<br/>Retry ×2] --> OrderConfirmed([OrderConfirmed: Succeed])
    SendConfirmation -. failed .-> MarkNotificationFailed --> OrderConfirmed

    LoadOrder -. unreadable file .-> SetInvalidFile --> RejectOrder
    IsOrderValid -- no --> SetInvalidOrder --> RejectOrder
    CanFulfill -- customer not eligible --> SetCustomerRejected --> RejectOrder
    CanFulfill -- item unavailable --> SetItemsUnavailable --> RejectOrder
    ReserveInventory -. out of stock .-> SetOutOfStock --> RejectOrder
    ProcessPayment -. declined or retries used up .-> ReleaseAfterPaymentFailure --> SetPaymentFailed --> RejectOrder
    CommitOrder -. unexpected error .-> RefundAfterError --> IsAlreadyConfirmed{IsAlready<br/>Confirmed?}
    IsAlreadyConfirmed -- no --> ReleaseAfterError --> SetSystemError --> RejectOrder
    IsAlreadyConfirmed -- yes --> SendConfirmation
    RejectOrder --> SendRejectionNotice --> OrderRejected([OrderRejected: Fail])

    classDef ok fill:#b2f2bb,stroke:#2b8a3e,color:#000
    classDef bad fill:#ffc9c9,stroke:#c92a2a,color:#000
    class OrderConfirmed,DuplicateIgnored ok
    class OrderRejected bad
```

Solid arrows are normal transitions, dotted arrows are `Catch` routes. To keep the diagram readable it leaves out
the rare error routes:

- An unexpected error before the reservation goes to `SetSystemError`; from `ReserveInventory` or
  `ProcessPayment` it goes to `RefundAfterError`.
- If a release or refund still fails after its retries, the execution ends in `CompensationFailed` (Fail, manual action).
- If the rejection cannot be written to the database, it ends in `PersistenceFailed` (Fail).

<details>
<summary><b>Full workflow definition: order processing (ASL JSON)</b> (click to open, then use the copy button)</summary>

```json
{
  "Comment": "SE 4458 - Order processing workflow (STANDARD). Triggered by S3 -> EventBridge with input {\"source\": {\"bucket\", \"key\", \"eventId\", \"eventTime\"}}. Stock model: reserve -> pay -> commit, release on failure.",
  "QueryLanguage": "JSONPath",
  "StartAt": "Initialize",
  "States": {
    "Initialize": {
      "Type": "Pass",
      "Comment": "Creates every state field up front so later JSONPath references never point to a missing path.",
      "Parameters": {
        "source.$": "$.source",
        "executionArn.$": "$$.Execution.Id",
        "order": null,
        "validation": null,
        "registration": null,
        "checks": { "customer": null, "items": [] },
        "pricing": null,
        "reservation": null,
        "payment": null,
        "commit": null,
        "refund": null,
        "rejection": null,
        "error": null
      },
      "Next": "LoadOrder"
    },

    "LoadOrder": {
      "Type": "Task",
      "Comment": "Reads the uploaded JSON file from S3.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-load-order",
      "Parameters": {
        "bucket.$": "$.source.bucket",
        "key.$": "$.source.key"
      },
      "ResultPath": "$.order",
      "TimeoutSeconds": 30,
      "Retry": [
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["InvalidOrderFileError"], "ResultPath": "$.error", "Next": "SetInvalidFile" },
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "SetSystemError" }
      ],
      "Next": "ValidateOrder"
    },

    "ValidateOrder": {
      "Type": "Task",
      "Comment": "Structural / format validation (assumption A1).",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-validate-order",
      "InputPath": "$.order",
      "ResultPath": "$.validation",
      "TimeoutSeconds": 30,
      "Retry": [
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "SetSystemError" }
      ],
      "Next": "IsOrderValid"
    },

    "IsOrderValid": {
      "Type": "Choice",
      "Choices": [
        { "Variable": "$.validation.valid", "BooleanEquals": false, "Next": "SetInvalidOrder" }
      ],
      "Default": "RegisterOrder"
    },

    "RegisterOrder": {
      "Type": "Task",
      "Comment": "Idempotency gate: creates the PROCESSING record or reports a duplicate orderId.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-register-order",
      "Parameters": {
        "order.$": "$.order",
        "source.$": "$.source",
        "executionArn.$": "$.executionArn"
      },
      "ResultPath": "$.registration",
      "TimeoutSeconds": 30,
      "Retry": [
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "SetSystemError" }
      ],
      "Next": "IsDuplicate"
    },

    "IsDuplicate": {
      "Type": "Choice",
      "Choices": [
        { "Variable": "$.registration.isDuplicate", "BooleanEquals": true, "Next": "DuplicateIgnored" }
      ],
      "Default": "RunChecks"
    },

    "DuplicateIgnored": {
      "Type": "Succeed",
      "Comment": "Same orderId was already submitted: no payment, no inventory change (T8)."
    },

    "RunChecks": {
      "Type": "Parallel",
      "Comment": "Customer eligibility and product checks are independent of each other, so they run in parallel.",
      "Branches": [
        {
          "StartAt": "CheckCustomer",
          "States": {
            "CheckCustomer": {
              "Type": "Task",
              "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-check-customer",
              "Parameters": { "customerId.$": "$.order.customerId" },
              "TimeoutSeconds": 30,
              "Retry": [
                {
                  "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
                  "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
                }
              ],
              "End": true
            }
          }
        },
        {
          "StartAt": "CheckItems",
          "States": {
            "CheckItems": {
              "Type": "Map",
              "Comment": "One CheckProduct per order item (price + availability from the Products table).",
              "ItemsPath": "$.order.items",
              "ItemSelector": {
                "productId.$": "$$.Map.Item.Value.productId",
                "quantity.$": "$$.Map.Item.Value.quantity"
              },
              "MaxConcurrency": 10,
              "ItemProcessor": {
                "ProcessorConfig": { "Mode": "INLINE" },
                "StartAt": "CheckProduct",
                "States": {
                  "CheckProduct": {
                    "Type": "Task",
                    "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-check-product",
                    "TimeoutSeconds": 30,
                    "Retry": [
                      {
                        "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
                        "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
                      }
                    ],
                    "End": true
                  }
                }
              },
              "End": true
            }
          }
        }
      ],
      "ResultSelector": {
        "customer.$": "$[0]",
        "items.$": "$[1]"
      },
      "ResultPath": "$.checks",
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "SetSystemError" }
      ],
      "Next": "CanFulfill"
    },

    "CanFulfill": {
      "Type": "Choice",
      "Comment": "JSONata is used only here: 'is any Map result unavailable?' cannot be expressed with JSONPath Choice rules.",
      "QueryLanguage": "JSONata",
      "Choices": [
        { "Condition": "{% $states.input.checks.customer.eligible = false %}", "Next": "SetCustomerRejected" },
        { "Condition": "{% $count($states.input.checks.items[available = false]) > 0 %}", "Next": "SetItemsUnavailable" }
      ],
      "Default": "CalculateTotal"
    },

    "CalculateTotal": {
      "Type": "Task",
      "Comment": "Subtotal, 10% discount above $500, $15 express charge; prices are snapshotted here.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-calculate-total",
      "Parameters": {
        "orderId.$": "$.order.orderId",
        "items.$": "$.checks.items",
        "deliveryType.$": "$.order.deliveryType"
      },
      "ResultPath": "$.pricing",
      "TimeoutSeconds": 30,
      "Retry": [
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "SetSystemError" }
      ],
      "Next": "ReserveInventory"
    },

    "ReserveInventory": {
      "Type": "Task",
      "Comment": "Holds stock before payment. Exactly one of two racing orders can reserve the last unit.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-reserve-inventory",
      "Parameters": {
        "orderId.$": "$.order.orderId",
        "items.$": "$.pricing.items"
      },
      "ResultPath": "$.reservation",
      "TimeoutSeconds": 30,
      "Retry": [
        { "ErrorEquals": ["TransactionConflictError"], "IntervalSeconds": 1, "MaxAttempts": 5, "BackoffRate": 1.5, "JitterStrategy": "FULL" },
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["OutOfStockError"], "ResultPath": "$.error", "Next": "SetOutOfStock" },
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "RefundAfterError" }
      ],
      "Next": "ProcessPayment"
    },

    "ProcessPayment": {
      "Type": "Task",
      "Comment": "Simulated, idempotent payment. Temporary failures are retried; permanent failures release the reservation.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-process-payment",
      "Parameters": {
        "orderId.$": "$.order.orderId",
        "amount.$": "$.pricing.totalAmount",
        "paymentMethod.$": "$.order.paymentMethod",
        "order.$": "$.order",
        "retryCount.$": "$$.State.RetryCount"
      },
      "ResultPath": "$.payment",
      "TimeoutSeconds": 30,
      "Retry": [
        { "ErrorEquals": ["TransientPaymentError"], "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL" },
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["PaymentDeclinedError", "TransientPaymentError"], "ResultPath": "$.error", "Next": "ReleaseAfterPaymentFailure" },
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "RefundAfterError" }
      ],
      "Next": "CommitOrder"
    },

    "CommitOrder": {
      "Type": "Task",
      "Comment": "One transaction: order CONFIRMED + reserved stock deducted from on-hand stock. Idempotent, so a timeout is retried too.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-commit-order",
      "Parameters": {
        "orderId.$": "$.order.orderId",
        "pricing.$": "$.pricing",
        "payment.$": "$.payment"
      },
      "ResultPath": "$.commit",
      "TimeoutSeconds": 30,
      "Retry": [
        { "ErrorEquals": ["TransactionConflictError"], "IntervalSeconds": 1, "MaxAttempts": 5, "BackoffRate": 1.5, "JitterStrategy": "FULL" },
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException", "Sandbox.Timedout", "Lambda.Unknown", "States.Timeout"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "RefundAfterError" }
      ],
      "Next": "SendConfirmation"
    },

    "SendConfirmation": {
      "Type": "Task",
      "Comment": "Runs after payment and never loops back, so a notification failure cannot repeat the payment.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-send-notification",
      "Parameters": {
        "orderId.$": "$.order.orderId",
        "outcome": "CONFIRMED",
        "customer.$": "$.checks.customer",
        "totalAmount.$": "$.pricing.totalAmount",
        "order.$": "$.order"
      },
      "ResultPath": "$.notification",
      "TimeoutSeconds": 30,
      "Retry": [
        { "ErrorEquals": ["NotificationError"], "IntervalSeconds": 1, "MaxAttempts": 2, "BackoffRate": 2, "JitterStrategy": "FULL" },
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.notificationError", "Next": "MarkNotificationFailed" }
      ],
      "Next": "OrderConfirmed"
    },

    "MarkNotificationFailed": {
      "Type": "Task",
      "Comment": "Direct DynamoDB integration (no Lambda): the order stays CONFIRMED, only the notification is marked FAILED.",
      "Resource": "arn:aws:states:::dynamodb:updateItem",
      "Parameters": {
        "TableName": "se4458-Orders",
        "Key": { "orderId": { "S.$": "$.order.orderId" } },
        "UpdateExpression": "SET notificationStatus = :s, notificationError = :e",
        "ExpressionAttributeValues": {
          ":s": { "S": "FAILED" },
          ":e": { "S.$": "$.notificationError.Error" }
        }
      },
      "ResultPath": null,
      "Retry": [
        { "ErrorEquals": ["States.ALL"], "IntervalSeconds": 1, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL" }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.markError", "Next": "OrderConfirmed" }
      ],
      "Next": "OrderConfirmed"
    },

    "OrderConfirmed": {
      "Type": "Succeed",
      "Comment": "Order paid, confirmed and inventory updated."
    },

    "SetInvalidFile": {
      "Type": "Pass",
      "Parameters": { "reason": "INVALID_FORMAT", "failedStep": "LoadOrder", "details.$": "$.error.Cause" },
      "ResultPath": "$.rejection",
      "Next": "RejectOrder"
    },

    "SetInvalidOrder": {
      "Type": "Pass",
      "Parameters": { "reason": "INVALID_ORDER", "failedStep": "ValidateOrder", "details.$": "States.JsonToString($.validation.errors)" },
      "ResultPath": "$.rejection",
      "Next": "RejectOrder"
    },

    "SetCustomerRejected": {
      "Type": "Pass",
      "Parameters": {
        "reason.$": "$.checks.customer.reason",
        "failedStep": "CheckCustomer",
        "details.$": "States.Format('Customer {} is not eligible', $.order.customerId)"
      },
      "ResultPath": "$.rejection",
      "Next": "RejectOrder"
    },

    "SetItemsUnavailable": {
      "Type": "Pass",
      "QueryLanguage": "JSONata",
      "Output": "{% $merge([$states.input, {'rejection': {'reason': $count($states.input.checks.items[reason = 'PRODUCT_NOT_FOUND']) > 0 ? 'PRODUCT_NOT_FOUND' : 'INSUFFICIENT_STOCK', 'failedStep': 'CheckProduct', 'details': $join([$states.input.checks.items[available = false].(productId & ': ' & reason & ' (requested ' & $string(requestedQuantity) & ', available ' & $string(availableQuantity) & ')')], '; ')}}]) %}",
      "Next": "RejectOrder"
    },

    "SetOutOfStock": {
      "Type": "Pass",
      "Parameters": { "reason": "OUT_OF_STOCK", "failedStep": "ReserveInventory", "details.$": "$.error.Cause" },
      "ResultPath": "$.rejection",
      "Next": "RejectOrder"
    },

    "ReleaseAfterPaymentFailure": {
      "Type": "Task",
      "Comment": "Payment failed: give the reserved stock back.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-release-inventory",
      "Parameters": {
        "orderId.$": "$.order.orderId",
        "items.$": "$.pricing.items"
      },
      "ResultPath": "$.release",
      "TimeoutSeconds": 30,
      "Retry": [
        { "ErrorEquals": ["TransactionConflictError"], "IntervalSeconds": 1, "MaxAttempts": 5, "BackoffRate": 1.5, "JitterStrategy": "FULL" },
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.compensationError", "Next": "CompensationFailed" }
      ],
      "Next": "SetPaymentFailed"
    },

    "SetPaymentFailed": {
      "Type": "Pass",
      "QueryLanguage": "JSONata",
      "Output": "{% $merge([$states.input, {'rejection': {'reason': $states.input.error.Error = 'PaymentDeclinedError' ? 'PAYMENT_DECLINED' : 'PAYMENT_UNAVAILABLE', 'failedStep': 'ProcessPayment', 'details': $states.input.error.Cause}}]) %}",
      "Next": "RejectOrder"
    },

    "RefundAfterError": {
      "Type": "Task",
      "Comment": "Compensation for an unexpected error: refund if a payment was taken and the order is not confirmed (no-op otherwise).",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-refund-payment",
      "Parameters": { "orderId.$": "$.order.orderId" },
      "ResultPath": "$.refund",
      "TimeoutSeconds": 30,
      "Retry": [
        { "ErrorEquals": ["States.ALL"], "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL" }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.compensationError", "Next": "CompensationFailed" }
      ],
      "Next": "IsAlreadyConfirmed"
    },

    "IsAlreadyConfirmed": {
      "Type": "Choice",
      "Comment": "CommitOrder may have confirmed the order although its reply was lost. Then nothing is undone.",
      "Choices": [
        { "Variable": "$.refund.orderConfirmed", "BooleanEquals": true, "Next": "SendConfirmation" }
      ],
      "Default": "ReleaseAfterError"
    },

    "ReleaseAfterError": {
      "Type": "Task",
      "Comment": "Compensation for an unexpected error: release the reservation (no-op if none).",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-release-inventory",
      "Parameters": {
        "orderId.$": "$.order.orderId",
        "items.$": "$.pricing.items"
      },
      "ResultPath": "$.release",
      "TimeoutSeconds": 30,
      "Retry": [
        { "ErrorEquals": ["States.ALL"], "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL" }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.compensationError", "Next": "CompensationFailed" }
      ],
      "Next": "SetSystemError"
    },

    "SetSystemError": {
      "Type": "Pass",
      "Comment": "Unexpected technical error. The exact failed state is visible in the execution history (executionArn is stored on the order).",
      "Parameters": {
        "reason": "SYSTEM_ERROR",
        "failedStep": "SeeExecutionHistory",
        "details.$": "States.Format('{}: {}', $.error.Error, $.error.Cause)"
      },
      "ResultPath": "$.rejection",
      "Next": "RejectOrder"
    },

    "RejectOrder": {
      "Type": "Task",
      "Comment": "Every rejection path ends here: persists REJECTED with reason and failed step.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-reject-order",
      "Parameters": {
        "order.$": "$.order",
        "source.$": "$.source",
        "executionArn.$": "$.executionArn",
        "rejection.$": "$.rejection",
        "pricing.$": "$.pricing",
        "refund.$": "$.refund"
      },
      "ResultPath": "$.rejectResult",
      "TimeoutSeconds": 30,
      "Retry": [
        { "ErrorEquals": ["States.ALL"], "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL" }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.persistError", "Next": "PersistenceFailed" }
      ],
      "Next": "SendRejectionNotice"
    },

    "SendRejectionNotice": {
      "Type": "Task",
      "Comment": "Best effort: a failed rejection notice does not change the outcome.",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-send-notification",
      "Parameters": {
        "orderId.$": "$.rejectResult.orderId",
        "outcome": "REJECTED",
        "customer.$": "$.checks.customer",
        "reason.$": "$.rejection.reason",
        "order.$": "$.order",
        "recordOnOrder.$": "$.rejectResult.persisted"
      },
      "ResultPath": "$.notification",
      "TimeoutSeconds": 30,
      "Retry": [
        { "ErrorEquals": ["NotificationError"], "IntervalSeconds": 1, "MaxAttempts": 1, "BackoffRate": 2 }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.notificationError", "Next": "OrderRejected" }
      ],
      "Next": "OrderRejected"
    },

    "OrderRejected": {
      "Type": "Fail",
      "Comment": "Business rejection, persisted as REJECTED. Shown as a failed execution in the console.",
      "ErrorPath": "$.rejection.reason",
      "CausePath": "States.Format('Order {} rejected at {}: {}', $.rejectResult.orderId, $.rejection.failedStep, $.rejection.details)"
    },

    "CompensationFailed": {
      "Type": "Fail",
      "Comment": "Refund or release failed after retries: manual action needed (known limitation A10).",
      "Error": "CompensationFailed",
      "CausePath": "States.Format('Manual action needed for order {}', $.order.orderId)"
    },

    "PersistenceFailed": {
      "Type": "Fail",
      "Comment": "The REJECTED result could not be written after retries.",
      "Error": "PersistenceFailed",
      "CausePath": "States.Format('Could not persist rejection for source {}', $.source.key)"
    }
  }
}
```

</details>

| Required element | Where |
|---|---|
| Task states invoking Lambda | 15 Lambda task states calling 13 functions (plus one direct DynamoDB task, `MarkNotificationFailed`) |
| Choice | `IsOrderValid`, `IsDuplicate`, `CanFulfill`, `IsAlreadyConfirmed` |
| Parallel | `RunChecks` – customer check and product checks do not depend on each other |
| Map | `CheckItems` – one `CheckProduct` per order item |
| Retry | Every Lambda task retries `Lambda.*` service errors (2 s, ×3, backoff 2, full jitter). Business retries: `TransientPaymentError` (payment), `TransactionConflictError` (reserve / commit / release), `NotificationError` (notification) |
| Catch | Every task; routes to a rejection, a compensation or a notification-failure path |
| Termination states | `OrderConfirmed` and `DuplicateIgnored` (Succeed), `OrderRejected`, `CompensationFailed`, `PersistenceFailed` (Fail) |

**Data passed between states.** Every step writes its result to its own field with `ResultPath`, so the
whole history of the order stays in the state and later steps can use earlier results:
`$.source`, `$.executionArn`, `$.order`, `$.validation`, `$.registration`, `$.checks {customer, items[]}`,
`$.pricing`, `$.reservation`, `$.payment`, `$.commit`, `$.notification`; on failure paths also `$.error`,
`$.rejection {reason, failedStep, details}`, `$.release`, `$.refund` and `$.rejectResult`.
`Initialize` creates the fields that later steps read (`order` … `payment`) as empty values, so a reference to
a step that did not run never fails.
All rejection paths set `$.rejection` and meet in one `RejectOrder` task; `OrderRejected` takes its error
code and cause from it (`ErrorPath`, `CausePath`), so the console shows *why* and *where* an order failed.

`CanFulfill`, `SetItemsUnavailable` and `SetPaymentFailed` use JSONata: "is any Map result unavailable?"
cannot be expressed with a JSONPath Choice rule. The rest of the workflow uses JSONPath.

### 3.2 Reporting workflow – [`statemachines/reporting.asl.json`](statemachines/reporting.asl.json)

Input from EventBridge Scheduler: `{"scheduledTime": "<aws.scheduler.scheduled-time>", "windowMinutes": 5}`

```mermaid
flowchart TD
    Start([EventBridge Scheduler]) --> GenerateReport[GenerateReport<br/>Lambda: query orders of the period] --> HasOrders{HasOrders?}
    HasOrders -- yes --> SaveReport[SaveReport<br/>S3 putObject] --> ReportGenerated([ReportGenerated: Succeed])
    HasOrders -- no --> MarkEmptyReport[MarkEmptyReport<br/>adds a note] --> SaveReport
    GenerateReport & SaveReport -. error .-> ReportFailed([ReportFailed: Fail])

    classDef ok fill:#b2f2bb,stroke:#2b8a3e,color:#000
    classDef bad fill:#ffc9c9,stroke:#c92a2a,color:#000
    class ReportGenerated ok
    class ReportFailed bad
```

<details>
<summary><b>Full workflow definition: reporting (ASL JSON)</b> (click to open, then use the copy button)</summary>

```json
{
  "Comment": "SE 4458 - Scheduled reporting workflow (STANDARD). Started by EventBridge Scheduler with input {\"scheduledTime\": \"<aws.scheduler.scheduled-time>\", \"windowMinutes\": n}. Summarises orders finalised in [scheduledTime - windowMinutes, scheduledTime) and stores the report in S3.",
  "QueryLanguage": "JSONPath",
  "StartAt": "GenerateReport",
  "States": {
    "GenerateReport": {
      "Type": "Task",
      "Comment": "Queries ProcessedDateIndex for the window and builds the summary (counts, revenue, timestamp).",
      "Resource": "arn:aws:lambda:eu-north-1:123456789012:function:se4458-generate-report",
      "TimeoutSeconds": 310,
      "Retry": [
        {
          "ErrorEquals": ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "ReportFailed" }
      ],
      "Next": "HasOrders"
    },

    "HasOrders": {
      "Type": "Choice",
      "Choices": [
        { "Variable": "$.orderCount", "NumericEquals": 0, "Next": "MarkEmptyReport" }
      ],
      "Default": "SaveReport"
    },

    "MarkEmptyReport": {
      "Type": "Pass",
      "Comment": "An empty period still produces a report (all zeros) so a missing report always means a failure (assumption A14).",
      "Result": "No orders processed in this period",
      "ResultPath": "$.report.note",
      "Next": "SaveReport"
    },

    "SaveReport": {
      "Type": "Task",
      "Comment": "Direct S3 SDK integration (no Lambda needed to write a file).",
      "Resource": "arn:aws:states:::aws-sdk:s3:putObject",
      "Parameters": {
        "Bucket": "se4458-reports-123456789012",
        "Key.$": "$.s3Key",
        "Body.$": "$.report",
        "ContentType": "application/json"
      },
      "ResultPath": "$.saved",
      "Retry": [
        { "ErrorEquals": ["States.ALL"], "IntervalSeconds": 2, "MaxAttempts": 3, "BackoffRate": 2, "JitterStrategy": "FULL" }
      ],
      "Catch": [
        { "ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "ReportFailed" }
      ],
      "Next": "ReportGenerated"
    },

    "ReportGenerated": {
      "Type": "Succeed"
    },

    "ReportFailed": {
      "Type": "Fail",
      "Comment": "Report could not be generated or stored; the next scheduled run is independent.",
      "ErrorPath": "$.error.Error",
      "CausePath": "$.error.Cause"
    }
  }
}
```

</details>

Example report (T11, generated by the scheduler):

```json
{
  "reportId": "RPT-20261226T201000Z-1b1cd1",
  "generatedAt": "2026-12-26T20:10:29.023Z",
  "periodStart": "2026-12-26T20:05:00.000Z",
  "periodEnd": "2026-12-26T20:10:00.000Z",
  "windowMinutes": 5,
  "totalProcessedOrders": 7,
  "successfulOrders": 5,
  "rejectedOrders": 2,
  "totalRevenue": 2247,
  "currency": "USD",
  "rejectionsByReason": {"OUT_OF_STOCK": 1, "PAYMENT_DECLINED": 1},
  "note": null
}
```

The test run produced 12 final orders, but 5 of them finished before 20:05 and belong to the previous window (A13).

### 3.3 Why Standard workflows

Both workflows are **Standard**. The short answer: the order workflow takes a payment, so it needs
exactly-once execution, and the assignment asks to show and explain each execution, which the Standard
execution history does out of the box. The full comparison with Express, including cost, is in
[Q1](#q1-workflow-selection--standard-or-express) and [Section 10](#10-cost-analysis).

---

## 4. Database Design and Selection

**Amazon DynamoDB, on-demand capacity.** Full data model: [`db/data-model.md`](db/data-model.md).

| Table | Key | Content |
|---|---|---|
| `se4458-Customers` | `customerId` | name, email, `status` (`ACTIVE` / `BLOCKED`) |
| `se4458-Products` | `productId` | name, `unitPrice`, `onHandQuantity`, `availableQuantity`, `reservedQuantity` |
| `se4458-Orders` | `orderId` | customer, status, **items with unit price at purchase**, totals, `processedAt`, reason and failed step, reservation / payment / notification status, source file and execution ARN |
| `se4458-Payments` | `orderId` | one payment per order: status, amount, attempts, paymentId |

- **Order items** are a list inside the order (always read and written with the order). Each item keeps
  `unitPrice` and `lineTotal` as they were at purchase time.
- **GSI `ProcessedDateIndex`** (`processedDate` + `processedAt`) is *sparse*: only finalised orders have
  `processedDate`, so the report queries exactly the orders that were confirmed or rejected in its window,
  without a table scan.
- **Stock model.** `availableQuantity` (sellable) is kept next to `onHandQuantity` (physical) and
  `reservedQuantity`, because DynamoDB conditions cannot calculate `onHand − reserved`. Reserve, release and
  commit are each one conditional transaction (see the data model).
- **Idempotency.** `Orders.orderId` and `Payments.orderId` are natural idempotency keys; `reservationStatus`
  (`RESERVED → COMMITTED | RELEASED`) makes every stock step safe to repeat.

Why DynamoDB rather than RDS: see [Q2](#q2-database-selection--rds-or-dynamodb).

---

## 5. Business Assumptions and Design Decisions

Each row follows the format required by the assignment: scenario → decision → reason → implementation → limitations.

| ID | Scenario / ambiguity | Decision | Reason | How it is implemented | Limitations / consequences |
|---|---|---|---|---|---|
| A1 | What is a valid order? | IDs match exactly, with no spaces or line breaks: `orderId` = `ORD-<number>` without a leading zero (1–10 digits), `customerId` = `CUST-<digits>`, `productId` = `P<digits>`; 1–20 items; each `quantity` a JSON integer 1–100 (not `2.0`, `"2"` or `true`); no duplicate `productId`; `paymentMethod` ∈ {CREDIT_CARD, DEBIT_CARD, BANK_TRANSFER}; `deliveryType` ∈ {STANDARD, EXPRESS} | Reject what can be decided from the file alone before touching the database; an ID that is written differently (`"ORD-1001\n"`, `"ORD-01001"`) would otherwise be a *different* key and bypass the duplicate check (A11); limits keep the state payload (256 KB) and DynamoDB transactions (100 items) safe | `validate-order` with `re.fullmatch` and the patterns in `shared/rules.py`, Choice `IsOrderValid` → `INVALID_ORDER`; unit tests in `tests/unit/test_validate_order.py` | Existence of customer / products is checked later against the database (A3). Fields the validator does not know (e.g. `coupon`) are ignored, not rejected, so the format can be extended |
| A2 | The file is not JSON, is empty, has no usable `orderId` or contains data the workflow cannot carry (`NaN`, broken Unicode, nesting deeper than 50 levels) | Reject as `INVALID_FORMAT`, stored under `INVALID-<file name>` | The result must still be persisted and traceable to the file | `load-order` raises `InvalidOrderFileError` → Catch → `reject-order` (`resolve_order_id`) | Two broken files with the same name share one record (the first one wins) |
| A3 | Unknown customer or product | Reject: `CUSTOMER_NOT_FOUND` / `PRODUCT_NOT_FOUND` | Eligibility, price and stock must come from the database | `check-customer`, `check-product`, Choice `CanFulfill` | – |
| A4 | When does the 10 % discount apply? | When the **subtotal of the items is strictly greater than $500**; exactly $500 gets no discount | The requirement says "above $500" | `calculate-total`: `discount = 10 % × subtotal if subtotal > 500` | – |
| A5 | How is the express charge applied? | +$15 for `EXPRESS`, added **after** the discount and not discounted; `STANDARD` is free | Delivery is a service fee, not a product price | `DELIVERY_CHARGES` in `shared/rules.py`. T1: 380 + 15 = **$395**; T5: 1580 − 158 + 15 = **$1437** | The $500 threshold does not include the delivery charge |
| A6 | Which price is charged, and what if it changes later? | The price read from the database during the product check is copied into the order and never recalculated. A price, discount or total written in the order file is **ignored**: only `productId` and `quantity` are taken from the file | Completed order amounts must not change (T10) | `check-product` → `calculate-total` → `commit-order` stores `items[].unitPrice`, `lineTotal`, totals | A price change between the check and the payment (seconds) is not applied to that order |
| A7 | When is inventory updated? | **Reservation model**: reserve before payment, deduct physical stock only when the order is confirmed, release on failure | No customer is charged for stock that is gone; failed payments need no refund; physical stock changes only for successful orders | `reserve-inventory` (available − q, reserved + q) → `process-payment` → `commit-order` (reserved − q, onHand − q) or `release-inventory` | Stock is held for the few seconds the payment takes |
| A8 | Two executions want the last unit at the same time | The first transaction to reach DynamoDB wins; the other is rejected **before payment** | DynamoDB conditional transactions are atomic | Condition `availableQuantity >= q` in one `TransactWriteItems` for all items. The loser is rejected as `INSUFFICIENT_STOCK` (at the check) or `OUT_OF_STOCK` (at the reservation) – T12 showed both | Arrival order is not strictly first-come-first-served (no global queue) |
| A9 | Temporary vs permanent payment failures | Separate error types: `TransientPaymentError` (e.g. gateway timeout) is retried; `PaymentDeclinedError` (e.g. card declined) is not | Retrying a declined card does not help; retrying a timeout usually does | Retry 2 s, ×3, backoff 2, jitter. Retries exhausted → `PAYMENT_UNAVAILABLE`; declined → `PAYMENT_DECLINED`; both release the reservation | In production the split would come from the provider's response codes |
| A10 | Payment succeeded but a later step fails | Confirmation and stock deduction are one transaction, so they cannot diverge. An unexpected error after payment is compensated: refund → release → reject (`SYSTEM_ERROR`) | Saga pattern: undo completed steps instead of leaving a paid but unconfirmed order | Catch on `CommitOrder` → `RefundAfterError` → `ReleaseAfterError` → `SetSystemError`; both compensation Lambdas are idempotent. The refund and the check "order is not `CONFIRMED`" are one transaction: if the commit succeeded and only its reply was lost, nothing is refunded and `IsAlreadyConfirmed` continues with the confirmation | If a compensation itself fails after retries the execution ends in `CompensationFailed` and needs manual action |
| A11 | How are duplicate submissions identified? | By `orderId`, permanently unique. Any later file with the same `orderId` – even if the first was rejected – is a duplicate and is ignored | One order = one payment and one stock deduction, also when S3/EventBridge deliver an event twice | `register-order`: `PutItem` with `attribute_not_exists(orderId)` → Choice `IsDuplicate` → `DuplicateIgnored` (Succeed). Payment and stock steps are additionally idempotent. `reject-order` can only reject an order that its own execution registered, so an invalid file that reuses the ID of an order in progress cannot cancel it | A customer must use a new `orderId` to resubmit a corrected order. A duplicate, or an invalid file that reuses an existing ID, gets no database record of its own; it is visible in the execution history and the logs |
| A12 | Customer notification fails | Retry twice, then keep the order `CONFIRMED` and mark `notificationStatus = FAILED`. A failed rejection notice is ignored | Notification comes after payment and the workflow never goes back, so it can never repeat the payment | `SendConfirmation` Retry → Catch → `MarkNotificationFailed` (direct DynamoDB update) → `OrderConfirmed` | No automatic re-send; the status shows which customers were not notified |
| A13 | Reporting period | Demo: every 5 minutes, window `[scheduledTime − 5 min, scheduledTime)`. Production: daily at 23:00 Europe/Istanbul with a 1440-minute window (template parameters) | The scheduler's *planned* time is used, so consecutive windows never overlap or leave gaps even if a run starts late | Scheduler input `<aws.scheduler.scheduled-time>`; `generate-report` queries the GSI per day in the window. Times are stored in UTC | An order finalised exactly at a window boundary belongs to the next window (half-open interval) |
| A14 | No orders in the period | A report is still written with all counts 0 and a note | A missing report then always means a failure | Choice `HasOrders` → `MarkEmptyReport` | – |
| A15 | What counts in the report? | Processed = `CONFIRMED` + `REJECTED`; revenue = sum of `totalAmount` of confirmed orders (delivery charges included). Duplicates and orders still `PROCESSING` are not counted | Only final results are meaningful | Sparse GSI: only final orders have `processedDate` | – |
| A16 | Customer eligibility | Only `status = ACTIVE` is eligible; `BLOCKED` → `CUSTOMER_BLOCKED`; any other value → `CUSTOMER_NOT_ELIGIBLE` | Simple, explicit rule | `check-customer` | – |
| A17 | How are payment and notification failures produced for testing? | An optional `simulation` field in the order file (`payment`: `TRANSIENT_FAILURE` / `PERMANENT_FAILURE`, `notification`: `FAILURE`) | The assignment allows simulation; tests must be repeatable | `process-payment` fails while `$$.State.RetryCount < 2` (passed in by the workflow) → succeeds on the 3rd attempt | A test hook in the order format; a real system would not accept it from customers |
| A18 | How is a rejected order represented in Step Functions? | Rejections end in the `OrderRejected` **Fail** state (with reason as error code); duplicates end in **Succeed** | A rejected order is visibly red in the console with the failed step; a duplicate is expected behaviour, not an error | `ErrorPath $.rejection.reason`, `CausePath` with order, step and details | Step Functions' `ExecutionsFailed` metric mixes business rejections and technical errors; the dashboard separates them by reason |
| A19 | Money, currency and time | USD, 2 decimals, `ROUND_HALF_UP`, Python `Decimal`; timestamps ISO-8601 UTC | Avoid floating-point errors; comparable timestamps | `shared/money.py`, `shared/clock.py` | Single currency |
| A20 | Where is the result of a file kept? | In the database (`status`, `rejectionReason`, `sourceKey`), not by copying the file to `approved/` or `rejected/` folders. The uploaded file stays unchanged in `incoming/` | The assignment asks for results in the database and does not allow S3 as its replacement; two places could disagree. Workflows that write no files to the orders bucket also cannot trigger themselves | `commit-order` / `reject-order` write the result; no function writes to the orders bucket | The S3 folder alone does not show which files were accepted; look up `sourceKey` in the Orders table |

---

## 6. Error Handling and Monitoring

| Failure | Where | Mechanism | Result | Shown by |
|---|---|---|---|---|
| File is not JSON / empty | LoadOrder | Catch `InvalidOrderFileError` | `REJECTED` / `INVALID_FORMAT`, Fail | T2 |
| Invalid fields | IsOrderValid | Choice | `REJECTED` / `INVALID_ORDER`, Fail | T2 |
| Blocked / unknown customer | CanFulfill | Choice | `CUSTOMER_BLOCKED` / `CUSTOMER_NOT_FOUND`, Fail | T4 |
| Not enough stock (check) | CanFulfill | Choice | `INSUFFICIENT_STOCK`, Fail | T3, T12 |
| Lost the race for the last unit | ReserveInventory | Catch `OutOfStockError` | `OUT_OF_STOCK`, Fail, nothing paid | T12 |
| DynamoDB transaction conflict / throttling | Reserve, Commit, Release | Retry `TransactionConflictError` (1 s, ×5) | Recovers transparently | design |
| Temporary payment failure | ProcessPayment | Retry `TransientPaymentError` (×3) | Recovers → `CONFIRMED` | T6 |
| Payment declined / retries exhausted | ProcessPayment | Catch → ReleaseInventory | `PAYMENT_DECLINED` / `PAYMENT_UNAVAILABLE`, stock released | T7 |
| Unexpected error after payment | CommitOrder | Catch → Refund → Release | `SYSTEM_ERROR`, payment refunded | T16 |
| Commit succeeded, reply lost | CommitOrder | Retry; then Refund detects the confirmed order → `IsAlreadyConfirmed` | `CONFIRMED`, payment kept | T19 |
| Notification failure | SendConfirmation | Retry → Catch → MarkNotificationFailed | `CONFIRMED`, `notificationStatus = FAILED`, Succeed | T13 |
| Duplicate submission | IsDuplicate | Choice | `DuplicateIgnored`, Succeed | T8 |
| Lambda throttling / service errors | every Lambda task | Common Retry with full jitter | Recovers transparently | design |
| Workflow could not be started | EventBridge target | Retry policy (24 h, 185 attempts) → SQS DLQ | Event kept for 14 days | design |

**How to find which operation failed and how it was handled**

1. **Step Functions console** → `se4458-order-processing` → the red execution. The graph shows the path; the
   error of the execution is the rejection reason (e.g. `PAYMENT_DECLINED`) and the cause names the step:
   `Order ORD-1007 rejected at ProcessPayment: …`. Retries are visible as repeated task events in the history (T6).
2. **DynamoDB** – the order record itself stores `status`, `rejectionReason`, `failedStep`, `rejectionDetails`,
   `reservationStatus`, `notificationStatus` and the `executionArn`.
3. **CloudWatch dashboard `se4458-order-processing`** – executions started / succeeded / failed for both
   workflows, EventBridge rule invocations and DLQ depth, Lambda errors and throttles, a table of rejected
   orders by reason and failed step, the latest outcomes and warnings, workflow duration (P50 / P95), Lambda
   duration (P95 per function) and the state of the alarm.
4. **Logs Insights** saved queries: `se4458/rejections-by-failed-step` and `se4458/order-timeline`
   (every step of one order, e.g. the two failed and one successful payment attempt of ORD-1006).
   Lambda logs are JSON with `orderId`, `step`, `reason` and `failedStep` fields; both state machines log
   at level `ALL` to `/aws/vendedlogs/states/…`.
5. **X-Ray traces** – CloudWatch → X-Ray traces → Traces. One trace per execution, with every Lambda call of the
   order on a timeline, so a slow step is visible at once.
6. **Alarm `se4458-technical-errors`** – goes to `ALARM` when an execution ends with `SYSTEM_ERROR`,
   `CompensationFailed` or `PersistenceFailed`. It does not use `ExecutionsFailed`, because rejected orders also end in
   a Fail state (A18). Tested on 2026-12-26: a blocked customer left it `OK`; an error after payment (T16) set it to `ALARM`.
   It is shown in the console and on the dashboard; it sends no e-mail.

These cover the three kinds of telemetry: **metrics** show that something is wrong, **traces** show which step is slow,
**logs** explain why.

---

## 7. Deployment and Configuration Instructions

### Prerequisites

- AWS account and the AWS CLI v2, signed in (this project used `aws login --profile se4458`; no access keys are stored anywhere)
- AWS SAM CLI, Python 3.13
- The scripts use the profile `se4458` and region `eu-north-1` by default
  (override with `AWS_PROFILE`, `AWS_REGION`, `SE4458_PREFIX`; see [`scripts/aws_env.py`](scripts/aws_env.py)).
  To deploy elsewhere, change `profile` / `region` in [`samconfig.toml`](samconfig.toml).

### Deploy

```bash
python3.13 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
sam build
sam deploy                      # stack se4458-order-processing, settings from samconfig.toml
.venv/bin/python scripts/seed_db.py
```

### Template parameters

| Parameter | Default | Meaning |
|---|---|---|
| `ProjectPrefix` | `se4458` | Prefix of every resource name |
| `LogRetentionDays` | `30` | Retention of all log groups |
| `ReportScheduleState` | `DISABLED` | Scheduler state after deploy (cost safety) |
| `ReportScheduleExpression` | `cron(0/5 * * * ? *)` | Demo: every 5 minutes. Production: `cron(0 23 * * ? *)` |
| `ReportScheduleTimezone` | `Europe/Istanbul` | Time zone of the cron expression |
| `ReportWindowMinutes` | `5` | Report period; must equal the schedule interval (production: `1440`) |

The EventBridge rule and the scheduler are defined in the template; their deployed configuration is
exported to [`config/eventbridge-rule.json`](config/eventbridge-rule.json) and [`config/scheduler.json`](config/scheduler.json).

### Use

```bash
.venv/bin/python scripts/upload_order.py tests/orders/T1_valid.json   # upload to incoming/ and follow the execution
.venv/bin/python scripts/scheduler.py on                               # enable the 5-minute report schedule
.venv/bin/python scripts/scheduler.py status                           # state and last reporting executions
.venv/bin/python scripts/scheduler.py run                              # run the reporting workflow now and print the report
.venv/bin/python scripts/scheduler.py off                              # disable the schedule again
.venv/bin/python scripts/run_scenarios.py --scheduler                  # all test scenarios -> tests/test-results.md
.venv/bin/python scripts/reset_db.py                                   # back to the seed data
.venv/bin/python -m pytest tests/unit                                  # unit tests (validation, pricing, simulation, report)
```

Without the script, any upload works: `aws s3 cp order.json s3://se4458-orders-<account>/incoming/order.json`.

### Remove everything

```bash
.venv/bin/python scripts/cleanup.py --dry-run   # list what would be deleted
.venv/bin/python scripts/cleanup.py             # delete (asks you to type the stack name)
```

[`scripts/cleanup.py`](scripts/cleanup.py) disables the schedule, empties both buckets, deletes the stack
(every resource in `template.yaml`), empties and deletes SAM's versioned deployment bucket
(`aws-sam-cli-managed-default`, skip with `--keep-sam-bucket`) and removes leftover log groups and layer versions.

---

## 8. Test Scenarios and Results

All scenarios were run on the deployed system by [`scripts/run_scenarios.py`](scripts/run_scenarios.py):
each order file is **uploaded to `incoming/`** (EventBridge starts the workflow), and the outcome is
checked in DynamoDB (order, payment, stock), not only by the execution status.
Inputs: [`tests/orders/`](tests/orders/) · seed data: [`db/seed/`](db/seed/) ·
full table with execution IDs: [`tests/test-results.md`](tests/test-results.md).

| # | Scenario | Input | Expected | Actual | Result |
|---|---|---|---|---|---|
| T1 | Valid order | `T1_valid.json` (P100×2, P200×1, EXPRESS) | Confirmed, $395 | CONFIRMED, $395 | ✅ |
| T2 | Invalid order | `T2_invalid_quantity.json` (quantity −1), `T2b_not_json.json` | Rejected | INVALID_ORDER @ValidateOrder; INVALID_FORMAT @LoadOrder | ✅ |
| T3 | Insufficient availability | `T3_insufficient_stock.json` (P300×5, stock 1) | Rejected, stock unchanged | INSUFFICIENT_STOCK @CheckProduct, stock unchanged | ✅ |
| T4 | Blocked customer | `T4_blocked_customer.json` (CUST-102) | Rejected | CUSTOMER_BLOCKED @CheckCustomer | ✅ |
| T5 | Multiple products | `T5_multiple_products.json` (3 products, EXPRESS) | All items processed, $1437 | CONFIRMED, $1437, Map ran 3 iterations | ✅ |
| T6 | Temporary payment failure | `T6_payment_temporary_failure.json` | Retry and recovery | 2 failed attempts, confirmed on the 3rd; 1 payment record | ✅ |
| T7 | Permanent payment failure | `T7_payment_permanent_failure.json` | Handled | PAYMENT_DECLINED, reservation released, stock unchanged | ✅ |
| T8 | Duplicate submission | `T8_duplicate_of_T1.json` (T1 content, new file) | No second payment / deduction | DuplicateIgnored; payment and stock unchanged | ✅ |
| T9 | Inventory after success | (after T1, T5, T6) | Inventory updated correctly | onHand = available = seed − sold, reserved 0 | ✅ |
| T10 | Price change after completion | P100 $150 → $200, then `T10_after_price_change.json` | Old amount unchanged | ORD-1001 still $395 (P100 at $150); ORD-1010 $200 | ✅ |
| T11 | Scheduled workflow | scheduler enabled | Report generated automatically | Scheduler run at 20:10 UTC (2026-12-26); report 7 / 5 / 2 / $2247 = database for that window | ✅ |
| T12 | Extra: last unit, two orders at once | `T12a/b_last_unit.json` uploaded in parallel | One confirmed, one rejected | ORD-1202 confirmed, ORD-1201 rejected; P300 0/0/0 | ✅ |
| T13 | Extra: notification failure | `T13_notification_failure.json` | Confirmed, payment once | CONFIRMED, notification FAILED, 1 payment attempt | ✅ |
| T14 | Extra: event filter | T1 content uploaded as `notes/T1_valid.json`, `manual/T1_valid.json`, `incoming/T1_valid.txt`, `incoming/T1_valid.JSON` | No execution started | 0 executions started (checked 25 s after the uploads, 2026-12-14 14:45 UTC); files deleted afterwards | ✅ |
| T15 | Extra: validation edge cases | T1 content with `orderId` `"ORD-1001\n"` and `"ORD-01001"`, `customerId` `" CUST-101 "`; T1 with `unitPrice: 0.01` and `totalAmount: 1` in the file (uploaded after T1) | First three rejected, ORD-1001 untouched; client price ignored | INVALID_ORDER @ValidateOrder for all three (no second payment for ORD-1001); ORD-1902 CONFIRMED at **$395** from database prices (2026-12-14) | ✅ |
| T16 | Extra: error after payment | Order for a temporary product whose `onHandQuantity` was set to 0 in the database, so `CommitOrder` fails after the payment | Payment refunded, stock released, order rejected | Payment `REFUNDED`, reservation `RELEASED`, order REJECTED / SYSTEM_ERROR (2026-12-26) | ✅ |
| T17 | Extra: invalid file reuses the ID of an order in progress | 8 valid orders; for each, a file with the same `orderId` and quantity −1 uploaded while the order was being processed | Valid orders are not affected | All 8 valid orders CONFIRMED, all 8 invalid files INVALID_ORDER (2026-12-26) | ✅ |
| T18 | Extra: 10 orders at once for one product | 10 orders of 3 units each uploaded in parallel, stock 10 | 3 confirmed, no overselling | 3 CONFIRMED, 7 rejected, stock 1/1/0 (onHand/available/reserved) (2026-12-26) | ✅ |
| T19 | Extra: commit succeeded but its reply was lost | Temporary copy of the workflow in which `CommitOrder` is always followed by `RefundAfterError` | Order stays confirmed and paid | Path `RefundAfterError` → `IsAlreadyConfirmed` → `SendConfirmation`; order CONFIRMED, payment `SUCCEEDED`, stock deducted once (2026-12-26) | ✅ |

T14–T19 were run by hand and are not part of `run_scenarios.py`; their test data was deleted afterwards.

Unit tests (`tests/unit`, 75 tests): validation rules (including IDs with spaces, a trailing newline or a leading zero, and
fields of the wrong type), unreadable files, who may reject an order, when a payment is refunded, pricing (discount boundary at $500, express), payment
simulation, report window and summary.

---

## 9. Architecture and Scalability Questions

### Q1. Workflow selection – Standard or Express?

**Standard, for both workflows.**

- **Reliability / semantics.** Standard runs each execution *exactly once*. The order workflow has a side
  effect that must not happen twice (payment). Express runs at-least-once (asynchronous) or at-most-once
  (synchronous). Our steps are idempotent, so Express would still be safe, but Standard gives this guarantee
  without relying on it.
- **Duration.** An order takes 1–2 seconds when the functions are warm and about 10 after a cold start, but the payment retries alone wait up to ~14 s
  (2 + 4 + 8 s with jitter) and a real payment provider could be slower. Standard allows up to one year,
  Express five minutes.
- **Visibility.** Standard keeps a full, visual execution history for 90 days: the graph, every retry and
  the failed step. That is exactly what the monitoring requirement (5.6) asks to demonstrate. Express
  history exists only in CloudWatch Logs.
- **Volume and cost.** Standard is billed per state transition ($0.025 per 1,000). We measured
  **~18–22 transitions per successful order** (6–20 for rejected, 7 for a duplicate). At the normal volume
  of "thousands of orders per day" this is about $0.50 per 1,000 orders. At the 100,000 orders/hour peak
  it becomes **~$50/hour**, while Express would cost **~$0.60/hour** (Section 10). So Express is the better
  choice for cost at very high volume.
- **What we would do in production:** keep a Standard parent for the part with side effects (reserve, pay,
  commit, compensation) and move the read-only, high-volume part (load, validate, checks, pricing) into an
  Express child workflow. That keeps exactly-once payment and history where it matters and removes most
  transitions from the bill.

### Q2. Database selection – RDS or DynamoDB?

**DynamoDB (on-demand).**

- **Concurrent Lambda invocations.** Lambda scales to hundreds of concurrent instances (our quota: 400).
  RDS uses connections; hundreds of short-lived Lambdas would exhaust them without RDS Proxy. DynamoDB is
  an HTTPS API with no connections, and on-demand mode scales throughput automatically.
- **Our access patterns are key-value.** Every read and write uses a primary key (`customerId`,
  `productId`, `orderId`); the only range query (orders of a period) is served by the sparse GSI.
  No joins are needed.
- **Consistency without locks.** Conditional writes and `TransactWriteItems` provide what an RDBMS would
  do with row locks: reserve stock only if `availableQuantity >= q`, confirm the order *and* deduct stock
  atomically, create an order only if the `orderId` does not exist.
- **Why not a relational database for inventory?** Strict stock levels and payments are a classic reason to choose RDS,
  because they need ACID transactions. DynamoDB has them too: `TransactWriteItems` changes the order and all its products
  together or not at all, and its conditions stop stock from going below zero (T12, T18). What we give up is joins
  and ad-hoc SQL. This system has fixed access patterns and does not need them; if the company wanted free analytical
  queries over orders, we would export the data to a relational database or data warehouse.
- **Document model.** An order and its items are one document, always read and written together, with the unit price
  copied in. In RDS the same read would join `Orders` and `OrderItems`.
- **Growth.** As concurrency increases, DynamoDB spreads items across partitions. The limit is a single
  hot item: one partition handles up to 1,000 write units per second, and concurrent transactions on the
  same product conflict (`TransactionConflict`). Our reserve/commit Lambdas turn that into
  `TransactionConflictError`, which the workflow retries with backoff and jitter. For a flash sale on one
  product, stock could be split across several items (sharded counters).
- **Costs and operations.** Pay per request, no server, no idle cost – it suits bursts ("100,000 orders
  per hour during campaigns") and a student budget.

### Q3. Parallel processing – what runs in parallel and what must be sequential?

| Operation | Depends on | Execution |
|---|---|---|
| Load file | the S3 event | first |
| Validate | the loaded order | sequential |
| Register (idempotency gate) | a valid `orderId` | sequential – must run before anything with side effects |
| **Customer check ‖ product checks** | only the order | **Parallel state** – independent reads |
| **Product check per item** | one item | **Map state** – items are independent (MaxConcurrency 10) |
| Calculate total | prices from all product checks | sequential (needs the Map result) |
| Reserve stock | the priced items | sequential |
| Payment | the total, and the stock being reserved | sequential – never charge for stock we cannot deliver |
| Commit (confirm + deduct stock) | a successful payment | sequential |
| Notification | the final result | sequential, last – a failure here cannot affect payment |

The rule: reads that do not depend on each other run in parallel; every step with a side effect runs in a
strict order because each one is the precondition of the next (no payment without reservation, no
confirmation without payment).

### Q4. Scalability – 100,000 order files within one hour

100,000 orders/hour is about **28 orders per second** on average; uploads may also arrive in bursts.
With our measured numbers (≈ 20 state transitions and ≈ 11 Lambda invocations per order), the
account's current quotas in `eu-north-1` (read from Service Quotas) are the first bottlenecks:

| Resource | Load at 28 orders/s | Quota | Effect |
|---|---|---|---|
| Step Functions `StartExecution` | 28/s | bucket 800, refill **150/s** | OK on average; a burst of thousands of uploads is throttled. EventBridge retries (our retry policy), then sends to the DLQ |
| Step Functions state transitions (Standard) | ≈ 560/s | bucket 800, refill **800/s** | ~70 % of the limit; retries and bursts push it over → executions slow down |
| Lambda concurrency | ≈ 30–90 concurrent (11 × ~0.1–0.3 s × 28/s) | **400** | OK; bursts hit 400 → `TooManyRequestsException` → our Retry with jitter |
| DynamoDB | ≈ 600 writes/s in total | on-demand | OK overall; a single popular product is a hot key (Q2) and creates transaction conflicts |
| Payment provider | 28 calls/s | external | Real providers have rate limits; retries add load |

**What would happen:** most orders are processed, but bursts are throttled at `StartExecution` and state
transitions, delays grow, and in the worst case events end up in the DLQ after 24 hours of retries.
Nothing is lost or processed twice (DLQ + idempotency), but nothing controls the rate either.

**How Amazon SQS improves this:** put a queue between S3 and the workflow
(S3 → EventBridge → **SQS** → EventBridge Pipes or a small Lambda → `StartExecution`).

- The queue **absorbs bursts**: 100,000 uploads in a few minutes become messages that are consumed at a
  controlled rate (batch size, consumer concurrency) that stays under the Step Functions and Lambda quotas.
- **Backpressure and retries:** a message stays in the queue until the execution is started; failed
  messages go to a DLQ after `maxReceiveCount` – the same idea as our current EventBridge DLQ, but for
  normal flow and not only for failures.
- **Visibility:** queue depth and age of the oldest message show how far behind the system is.
- **What SQS does not solve:** the queue controls how fast executions *start*, not how they overlap afterwards, and
  one order can contain several products, so a FIFO queue grouped by product would not serialise the stock updates.
  Correct stock still comes from the conditional transactions; a lower consumer concurrency only makes conflicts rarer.
- Combined with the Standard parent / Express child split from Q1 and a quota increase for state
  transitions, this keeps 100,000 orders/hour within limits.

### Q5. Data consistency and reliability

**Two customers buy the last unit at the same time** – shown by T12 (two files uploaded at the same moment,
P300 stock 1):

1. Both executions may pass `CheckProduct` (a read, no lock).
2. `ReserveInventory` is one DynamoDB transaction with the condition `availableQuantity >= 1`.
   DynamoDB serialises the two transactions: exactly one succeeds (available 1 → 0, reserved 0 → 1).
3. The other transaction fails its condition → `OutOfStockError` → the order is rejected as `OUT_OF_STOCK`
   **before any payment**, so no refund is needed.
4. Stock can never become negative and is never sold twice. In one test run the second order was already
   stopped at the check (`INSUFFICIENT_STOCK`), in another at the reservation (`OUT_OF_STOCK`); both are the
   designed behaviour.

**Payment succeeds but a later operation fails:**

- The most important later step, confirming the order *and* deducting stock, is **one transaction**, so the
  order can never be confirmed without the stock deduction (or the other way round).
- If `CommitOrder` fails unexpectedly after its own retries, the workflow
  runs the **compensation (saga) path**: `RefundPayment` (Payments `SUCCEEDED → REFUNDED`) →
  `ReleaseInventory` (reserved stock back to available) → `RejectOrder` with `SYSTEM_ERROR` and
  `refundStatus`. Both compensation steps are idempotent, so retrying them is safe. T16 shows this path.
- If `CommitOrder` *did* confirm the order but its reply was lost (for example a timeout), a refund would be wrong.
  The step is idempotent and is retried first; after that, `RefundPayment` refunds only if the order is not
  `CONFIRMED` (one transaction), otherwise the workflow continues with the confirmation (T19).
- If the notification fails after payment, nothing is undone: the order stays confirmed and only
  `notificationStatus` becomes `FAILED` (A12, T13).
- If a compensation step itself keeps failing, the execution ends in `CompensationFailed` with the order
  ID, for manual handling (known limitation). In production we would alert on this state and use a
  provider with authorize/capture, so money is only captured after the order is committed.

---

## 10. Cost Analysis

### Why AWS (and not Azure Logic Apps / Functions)

The assignment is defined on AWS services (Step Functions, Lambda, EventBridge, EventBridge Scheduler, S3,
DynamoDB) and the account used has AWS Free-plan credits. As the numbers below show, the cost of this
project is a few cents, so there was no reason to move to Azure to use Azure credit.

### Prices used

List prices (AWS pricing pages, us-east-1 reference; `eu-north-1` prices are the same or slightly different –
check the AWS Pricing Calculator for exact regional values):

| Service | Price |
|---|---|
| Step Functions Standard | $0.025 per 1,000 state transitions (retries count as transitions) |
| Step Functions Express | $1.00 per 1M requests + duration (per GB-second, 64 MB steps) |
| Lambda (arm64) | $0.20 per 1M requests + ~$0.0000133 per GB-second (free tier: 1M requests, 400,000 GB-s per month) |
| DynamoDB on-demand | $0.625 per 1M write request units, $0.125 per 1M read request units (transactions cost 2×) |
| EventBridge | AWS service events (S3 → default bus) and rule delivery: free |
| EventBridge Scheduler | $1.00 per 1M invocations, 14M free per month |
| S3 | ~$0.005 per 1,000 PUT, ~$0.0004 per 1,000 GET, storage negligible here |
| CloudWatch Logs | ~$0.50 per GB ingested |

### What this project actually used

| Item | Usage during development and testing | Approx. cost |
|---|---|---|
| Order workflow | ~320 executions, ~5,000 state transitions (estimated) | ~$0.13 at list price (4,000 per month are free) |
| Reporting workflow | ~10 executions | < $0.01 |
| Lambda | ~2,700 invocations | $0 (free tier) |
| DynamoDB | ~70,000 write units, mostly the 8,000-order report test (Section 11) | ~$0.04 |
| S3, Scheduler, EventBridge | a few hundred requests | < $0.01 |
| CloudWatch Logs | ~50 MB | ~$0.02 |
| **Total** | | **about $0.20 at list prices**; Cost Explorer shows $0 for December (checked 2026-12-26) |

### Projection: 100,000 orders per hour

Per successful order: ≈ 20 state transitions, ≈ 11 Lambda invocations (~0.1 s × 256 MB each),
≈ 22 DynamoDB write units and ≈ 5 read units, 1 S3 PUT + 1 GET, ≈ 70 KB of logs.

| Service | Per hour at 100,000 orders | Share |
|---|---|---|
| Step Functions Standard (2M transitions) | **≈ $50.00** | ≈ 89 % |
| CloudWatch Logs (≈ 7 GB, level ALL with execution data) | ≈ $3.50 | 6 % |
| DynamoDB on-demand | ≈ $1.45 | 3 % |
| Lambda (1.1M requests, ≈ 27,500 GB-s) | ≈ $0.60 | 1 % |
| S3 requests | ≈ $0.55 | 1 % |
| EventBridge | $0 | – |
| **Total** | **≈ $56 per hour** | |

With the same workflow as **Express** (≈ 5 s per execution, 64 MB), orchestration would cost ≈ $0.10 for
requests + ≈ $0.50 for duration ≈ **$0.60 per hour** instead of $50. At peak volume orchestration is
therefore the main cost driver, which is why Q1 proposes a Standard + Express split, and why production
logging should drop to level `ERROR` without execution data.

### Decisions that keep the cost low

- Scheduler **DISABLED by default**; every `sam deploy` resets it to disabled; turned on only for the demo.
- 30-day log retention on every log group; on-demand DynamoDB (no idle capacity); no NAT gateways,
  VPCs or always-on servers.
- Direct service integrations instead of extra Lambdas (`SaveReport` → S3, `MarkNotificationFailed` → DynamoDB).
- A $5 monthly AWS Budget with e-mail alerts.
- X-Ray: the free tier covers 100,000 recorded traces per month; one execution is one trace.
- After the demo: everything is removed with `scripts/cleanup.py` (Section 7).

---

## 11. Known Limitations

- **Stuck orders on a crashed execution.** If an execution is stopped or aborted between
  reservation and commit, the order stays `PROCESSING` with stock `RESERVED`. Production fix: reservation
  expiry + a periodic cleanup workflow.
- **Manual action after a failed compensation** (`CompensationFailed`), see Q5.
- **Duplicate key is the `orderId` only.** A corrected order needs a new ID (A11). Two different files that
  reuse an ID by mistake are treated as duplicates.
- **Rejection notice after validation failures.** For orders rejected at `LoadOrder` / `ValidateOrder`
  the customer is not looked up (the data in an invalid file is not trusted), so the rejection notice is
  recorded as `SKIPPED_NO_CONTACT`.
- **Simulated payment and notification.** Failures are produced by the `simulation` field (A17); there is no
  real provider, no authorize/capture and no real e-mail.
- **No strict first-come-first-served** for simultaneous orders on the same product (A8).
- **Hot products** limit throughput through DynamoDB transaction conflicts (Q2, Q4).
- **`ExecutionsFailed` includes business rejections** because rejected orders end in a Fail state (A18).
- **Report window boundaries are in UTC**, and the GSI is eventually consistent: an order finalised in the
  last moment before a window closes could in theory be missed by that report.
- **Report at very high volume.** `generate-report` reads every order of the period, page by page. We measured about
  0.8 s for 6,400 orders, so its 300 s limit is enough for roughly 2 million orders per report (extrapolated). The index
  has one partition per day: after writing 8,000 orders in 7 s (about 1,100 per second, 40 times the 28 per second of
  Q4) the index lagged and a report started a few seconds later saw only 6,000–6,500 of them. Production fix: split the index key
  (`day#shard`) or keep running totals with DynamoDB Streams.
- **Single region, single currency (USD)**, no authentication on the upload side (anyone with S3 write access
  to `incoming/` can submit orders). In production customers would sign in with Amazon Cognito and get a presigned
  URL for one upload.
- **Lambda cold starts.** The first order after a quiet period took about 10 s, because every function had to start and
  open its first database connection; the following orders took 1–2 s (measured with T1-type orders). This is fine for background
  processing. If a customer were waiting for the answer, provisioned concurrency would remove the delay.
- **X-Ray shows Lambda calls, not single DynamoDB queries.** That would need the X-Ray SDK or OpenTelemetry in the code.
- **Not tested by fault injection:** DynamoDB transaction conflicts, Lambda throttling and the EventBridge
  DLQ are implemented and explained, but were not deliberately triggered in the test runs.

---

## 12. Repository Structure

```
├── README.md                      this file
├── template.yaml                  AWS SAM: all AWS resources
├── samconfig.toml                 stack name, region, profile (no secrets)
├── statemachines/
│   ├── order-processing.asl.json  order workflow (ASL)
│   └── reporting.asl.json         reporting workflow (ASL)
├── functions/
│   ├── shared/python/shared/      Lambda layer: errors, db, money, clock, rules, log
│   └── <name>/app.py              14 Lambda functions
├── config/
│   ├── eventbridge-rule.json      deployed EventBridge rule (exported)
│   └── scheduler.json             deployed EventBridge Scheduler schedule (exported)
├── db/
│   ├── data-model.md              DynamoDB data model
│   └── seed/                      customers.json, products.json
├── scripts/                       seed / reset DB, upload orders, scheduler control, scenario runner
├── tests/
│   ├── orders/                    sample order files T1–T13
│   ├── unit/                      pytest unit tests
│   └── test-results.md            test inputs, expected and actual results
├── docs/                         architecture diagram (.svg + Excalidraw source), demo video script
└── PLAN.md                        project plan and phase log (in Turkish)
```

No AWS credentials, access keys or passwords are stored in this repository: the CLI signs in with
`aws login` and resource names are derived from the account at runtime.
