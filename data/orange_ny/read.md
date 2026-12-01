# resilient_workflows_public

## Dashboard 

https://www.orangecountyny.gov/2361/Dashboard-Portal

https://ocdoh-epidemiology.github.io/Respiratory-Dashboard/

## notes dv
Data Sync. 
* the ED vists for respiratory illness are for Saturdays (nov 14)
* the hospitalization for each disease are for Wednesdays (nov 11)

Do we want a combined forecast for all respiratory illness? 
and then a separate hospitalization forecast for each disease?
Or do we want to keep them separate?  
I think the latter is more useful, but it would be nice to have a combined forecast as well.  I think the combined forecast would be a simple sum of the individual forecasts, but I’m not sure if that is the best way to do it.
I think we should discuss this with the OC team.

## emails
----
Orange County (NY) has someone who does coding and makes their dashboards. Thus, our "ideal" test would be if we have a series of scripts or instructions that we could pass along and they could simply implement on their side. In this way, we don't need access to their data, it may be less work for us, and we would test a new way of sharing our resources/ tools.

So, a question is whether it would be as simple as sharing say 3 scripts: i) this one retrieves the data and formats it in the correct way; ii) this one runs EpiNow2 on that data and outputs the results; iii) this one retrieves the outputs and post them in graphical format. Or something similar. And I wonder if each of these was done by David, Rishi and Tommy!

---
Sorry for not responding earlier to this.  I have to admit I’m not positive the exact shape of the support/extension.  I know it’s always been in the plans in some form, just trying to figure out the right cutoff point here.  Given the framing of your question (Ruy), I assume we are not going down a full-service path where our hub is doing the work on our servers and they are providing data and consuming our output (which I think was the Guam target, right?). The i-iii script assumption, seems to be that their servers are doing the work and we are providing support to replicate our process.

Focusing on my part (the ii script, for running EpiNow2).  We have the ResilientSeasonal simulator which is a currently private github repository with R code.  We also have that code wrapped up in a docker image, which means all dependencies are resolved and what can be is already compiled.  Finally, we ahve our ResilientSims API which is an online simulator tool that allows for configuration and running of ResilientSeasonal among other sims.  I could see three options for what we give them (just from the perspective of running EpiNow2):

1. we open source ResilientSeasonal so they can use it directly, I give them an Rscript command which runs it with a clear description of the inputs and outputs, and we ignore the simulator api

2. almost the same as (1), but our script invokes the dockerized version of ResilientSeasonal (if they have permission to run docker, which I guess is sometimes not allowed on government machines?)

3. they run directly through our simulator API


Letting them run directly through our API would be the least work for me as far as potential future deployments are concerned, but it would be a little work up front to add ownership by login for configuring and running sims.  Also I think there are some fixed files required by the ResilientSeasonal simulator (the delay files) which are not checked into the repository but which are not actual county data, so we’d have to give them those scripts separately or check them into our repo.

Sorry for the long response, I just realized I didn’t have a clear picture of our goals here.
