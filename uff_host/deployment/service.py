"""Public application boundary for one project at one station."""

from contextlib import contextmanager

from ..api import Rejected
from .models import RunState


class DeploymentAPI:
    """Queries may run on separate threads. A command session has one coordinator thread."""

    def __init__(self, project_id, store, executor_for):
        self.project_id = project_id
        self.store = store
        self.executor_for = executor_for

    def create_plan(self, policy, selection, **permissions):
        return self.executor_for(policy).plan(selection, **permissions)

    def inspect_run(self, run_id):
        plan = self.store.plan(run_id)
        self._scope(plan)
        return plan

    def _scope(self, plan):
        if (plan.project_id, plan.station_id) != (self.project_id, self.store.station_id):
            raise Rejected("DEPLOYMENT_PROJECT")

    def snapshot(self, run_id, after=0):
        return self.store.snapshot(self.project_id, run_id, after=after)

    def journal(self, query):
        return self.store.journal(self.project_id, query)

    @contextmanager
    def coordinator(self, plan):
        self._scope(plan)
        with self.executor_for(plan.policy).scheduler(self.store).open() as scheduler:
            yield RunCommands(scheduler, plan)


class RunCommands:
    """Commands are fenced to the immutable plan that opened this coordinator."""

    def __init__(self, scheduler, plan):
        self._scheduler, self._plan = scheduler, plan
        self.run_id = None

    def submit(self, approval, request_key):
        self.run_id = self._scheduler.submit(self._plan, approval, request_key).id
        return self.run_id

    def attach(self, run_id):
        if self._scheduler.store.plan(run_id).digest != self._plan.digest:
            raise Rejected("DEPLOYMENT_PLAN")
        self._scheduler.attach(run_id)
        self.run_id = run_id

    def start(self):
        if self._scheduler.store.run(self.run_id).state in {RunState.CREATED, RunState.BLOCKED, RunState.PAUSED}:
            self._scheduler.start(self.run_id)

    def pause(self, task_id=None):
        if task_id is None:
            self._scheduler.pause_run(self.run_id)
        else:
            self._scheduler.pause_task(self.run_id, task_id)

    def resume(self, task_id, evidence=None):
        self._scheduler.resume_task(self.run_id, task_id, evidence=evidence)

    def cancel(self, task_id):
        self._scheduler.cancel_task(self.run_id, task_id)

    def renew(self, approval):
        self._scheduler.store.renew_approval(self.run_id, approval)

    def poll(self, timeout=0):
        self._scheduler.poll(timeout=timeout)
