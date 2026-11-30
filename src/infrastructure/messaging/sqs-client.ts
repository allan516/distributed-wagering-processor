import { SQSClient } from '@aws-sdk/client-sqs';

export const SQS_CLIENT = Symbol('SQS_CLIENT');

export function createSqsClient(): SQSClient {
  const client = new SQSClient({
    region: process.env.AWS_REGION ?? 'us-east-1',
    endpoint: process.env.SQS_ENDPOINT ?? 'http://localhost:4566',
    credentials: {
      accessKeyId: process.env.AWS_ACCESS_KEY_ID ?? 'test',
      secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY ?? 'test',
    },
  });

  // LocalStack's optional auth token is sent as a header and never logged.
  const localStackAuthToken = process.env.LOCALSTACK_AUTH_TOKEN;
  if (localStackAuthToken) {
    client.middlewareStack.add(
      (next) => async (args) => {
        const request = args.request as { headers?: Record<string, string> };
        if (request.headers) request.headers['x-localstack-auth-token'] = localStackAuthToken;
        return next(args);
      },
      {
        name: 'localStackAuthTokenHeader',
        step: 'build',
        priority: 'high',
      },
    );
  }

  return client;
}
