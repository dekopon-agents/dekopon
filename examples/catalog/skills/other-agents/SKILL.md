---
name: other-agents
description: Use when work could be split up or handed over. Compares doing it yourself, starting a subagent, messaging one that is running and answering its questions.
---

# Working with other agents

| | What you get | What it costs |
| --- | --- | --- |
| Do it yourself | Everything you already know is in reach | Your steps, and every result stays in your context |
| Start a subagent with `dekopon agent spawn` | Several pieces at once, or another model's eye. Only the answer comes back to you | It knows nothing but the task you write, and sends your instructions and tools again at every step. It has the access you have, no more, and a time limit |
| Message a running one with `dekopon agent message` | It keeps what it has learned and can change course within seconds | One line in its context. A script it is running finishes first |

A few steps are usually cheaper to do than to explain.

## A subagent that might have questions

Start it as a job and end your script. If you know what it may lack, say so in the task:

```sh
dekopon agent spawn --model reviewer 'Review the notes for the next release. Ask me if you need to know which.' &
```

Its question reaches you at your next step, or starts a turn for you, and shows the command that answers it, such as `dekopon agent message 3.482913 "r-7313"`. Only the subagent that asked reads that answer. If your script waits for the subagent, you have its answer in the same script, but it can't ask you anything. Then it can only say what it was missing in its final answer.

A question sent while your script is still running, or waiting for another subagent, reaches you when the script ends.

If you are the subagent, `dekopon agent message 0 "which release?"` asks the agent that started you. Your time keeps running and an answer may never come, so carry on with what you can.

## Change a running subagent's task

Choose a model from `dekopon agent models`. For example, if it lists `reviewer`, run

```sh
dekopon agent spawn --model reviewer 'Review the notes for the next release.' &
```

It becomes a job. In a later step, `jobs` shows the number, model and seconds left. If it's job 3, run

```sh
dekopon agent message 3 "Focus on the upgrade steps."
```

Every running subagent in the job reads it at its next step. `--steer` stops the reply it is writing. It hears you a few seconds sooner, and the tokens of that reply are lost.
