---
name: other-agents
description: Use when work could be split up or handed over. Compares doing it yourself, starting a subagent, messaging one that is running and answering its questions.
---

# Working with other agents

| | What you get | What it costs |
| --- | --- | --- |
| Do it yourself | Everything you already know is in reach | Your steps, and every result stays in your context |
| Start a subagent with `dekopon agent spawn` | Several pieces at once, or another model's eye. Its answer includes the files it makes. You decide which to send. | It gets your task and only the files you share. Pick numbers from `asset ls` and repeat `--asset chat-asset:1001` on spawn or message. Each step resends your instructions and tools. It has the access you have, no more, and a time limit |
| Message a running one with `dekopon agent message` | It keeps what it has learned and can change course within seconds | One line in its context. A script it is running finishes first |

A few steps are usually cheaper to do than to explain.

If a finished subagent here already looked into this, message its ID whoever started it. It keeps what it read.

## A subagent that might have questions

Start it as a job and end your script. If you know what it may lack, say so in the task:

```sh
dekopon agent spawn --model reviewer 'Review the notes for the next release. Ask me if you need to know which.' &
```

A question can start a turn for you or queue for your next step or next turn. If your script is running, even if it's waiting for another subagent, you can't read the question until the script ends. If the asker finishes before you read it, the question is withdrawn.

Use the command shown with the question, such as `dekopon agent message s7 "r-7313"`, to answer only the subagent that asked. If your script waits for the subagent, you get its result in the same script, but the subagent can't ask you anything.

If you are the subagent, `dekopon agent message parent "which release?"` asks the agent that started you. Your time keeps running and an answer may never come, so carry on with what you can. Put anything unresolved in your final answer.

## Change a running subagent's task

Choose a model from `dekopon agent models`. For example, if it lists `reviewer`, run

```sh
dekopon agent spawn --model reviewer 'Review the notes for the next release.' &
```

It becomes a job. In a later step, `jobs` shows each subagent's ID, model, time left and task. For s7, run

```sh
dekopon agent message s7 "Focus on the upgrade steps."
```

Only s7 reads it at its next step. `--steer` stops the reply it is writing. It hears you a few seconds sooner, and the tokens of that reply are lost.

`kill s7` stops that subagent and its work. Its script can carry on, and you can message s7 again. `kill 3` stops the whole job.
