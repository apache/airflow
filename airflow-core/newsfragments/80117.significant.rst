Values returned by an upstream task to ``expand_kwargs`` are no longer templated

A task mapped with ``expand_kwargs`` over values returned by upstream tasks now receives those values
as they are, and Jinja in them is no longer rendered. ``expand`` already treats values returned by an
upstream task this way. Templates written in your Dag file, for example
``expand_kwargs([{"val": "{{ ds }}"}])``, are still rendered.

This includes dicts built from an upstream task's values with ``.map()``: a template written in the
``.map()`` function is not rendered either, as with ``expand``.

A value returned by an upstream task that ends in a template extension of the operator, such as
``.sql``, is no longer read as a template file either.

If a Dag relies on these values being rendered, render them in the upstream task, for example with
``context["task"].render_template(...)``, or return the content of the file instead of its name.

* Types of change

  * [ ] Dag changes
  * [ ] Config changes
  * [ ] API changes
  * [ ] CLI changes
  * [x] Behaviour changes
  * [ ] Plugin changes
  * [ ] Dependency changes
  * [ ] Code interface changes
