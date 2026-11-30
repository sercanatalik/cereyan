import { fireEvent, render, screen } from "@testing-library/react";
import { expect, test, vi } from "vitest";
import { HandoffEditor } from "@/components/handoff-editor";
import { emptyHandoff, parameterRow, ruleOf } from "@/lib/handoffs";

function editor(onSave = vi.fn()) {
  const initial = {
    ...emptyHandoff("extract"),
    to: "load",
    parameters: [parameterRow("day", "{{ result }}")],
  };
  render(
    <HandoffEditor
      initial={initial}
      rules={[]}
      targets={[{ name: "load", kind: "flow" }]}
      onSave={onSave}
      onCancel={() => {}}
    />,
  );
  return onSave;
}

test("editing a parameter's name keeps the same input, so typing does not lose focus", () => {
  editor();
  const name = screen.getByLabelText("Parameter 1 name");
  name.focus();
  fireEvent.change(name, { target: { value: "da" } });
  fireEvent.change(screen.getByLabelText("Parameter 1 name"), { target: { value: "date" } });
  const after = screen.getByLabelText("Parameter 1 name");
  expect(after).toBe(name);
  expect(after).toHaveValue("date");
  expect(document.activeElement).toBe(after);
});

test("an added parameter gets a row of its own, and ids never reach the rule", () => {
  const onSave = editor();
  fireEvent.click(screen.getByRole("button", { name: "Add parameter" }));
  fireEvent.change(screen.getByLabelText("Parameter 2 name"), { target: { value: "source" } });
  fireEvent.click(screen.getByTestId("save-handoff"));
  const [form, agentTarget, loop] = onSave.mock.calls[0];
  const ids = form.parameters.map((p: { id: number }) => p.id);
  expect(new Set(ids).size).toBe(2);
  const body = ruleOf(form, agentTarget, loop);
  expect(JSON.stringify(body)).not.toContain('"id"');
  expect(body.do[0].parameters).toEqual({ day: "{{ result }}", source: "{{ result }}" });
});
