import { executeWorkflow } from '@happy-crafter/workflow';

const result = await executeWorkflow({
  workflow: {
    id: 'workflow-only-consumer',
    nodes: [{
      id: 'greet',
      label: 'Greet',
      kind: 'apply',
      handler: async () => ({ greeting: 'hello from workflow' }),
    }],
  },
  initialCtx: {},
  emit: () => {},
});

if (result.greeting !== 'hello from workflow') {
  throw new Error('workflow-only example returned an unexpected result');
}

console.log(result.greeting);
