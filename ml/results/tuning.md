Autoencoder tuning. Training rows: 20,000. Validation half: 2,250 test rows; holdout half: 2,250 test rows. Each shape trained with 3 seeds (mean +/- std).

Shapes ranked on the Autoencoder alone (no range check), validation half:

| Shape | AUC | Recall at 1% FPR | Recall at alert line | False-alarm rate |
| --- | --- | --- | --- | --- |
| 12-6-3-6-12 (best) | 0.999 +/- 0.001 | 0.982 | 0.985 | 0.98% |
| 12-8-4-8-12 (current default) | 0.983 +/- 0.022 | 0.925 | 0.920 | 0.60% |
| 12-12-6-12-12 | 0.963 +/- 0.022 | 0.790 | 0.787 | 1.04% |
| 12-16-8-4-8-16-12 | 0.957 +/- 0.028 | 0.828 | 0.828 | 0.98% |
| 12-16-4-16-12 | 0.957 +/- 0.028 | 0.828 | 0.825 | 0.69% |
| 12-16-8-16-12 | 0.940 +/- 0.029 | 0.756 | 0.756 | 1.04% |

Final check on the untouched holdout half (mean over seeds):

| Shape | Autoencoder AUC | Recall | False alarms | + range check: recall | + range check: false alarms |
| --- | --- | --- | --- | --- | --- |
| 12-6-3-6-12 (best) | 1.000 | 0.985 | 0.98% | 1.000 | 1.04% |
| 12-8-4-8-12 (current default) | 0.981 | 0.912 | 1.02% | 1.000 | 1.09% |

Alert-threshold sweep for 12-6-3-6-12 (validation half, mean over seeds). The live alert line is 70.

| Alert at risk >= | Autoencoder alone: recall | false alarms | + range check: recall | false alarms |
| --- | --- | --- | --- | --- |
| 50 | 0.998 | 3.67% | 1.000 | 3.76% |
| 60 | 0.992 | 1.93% | 1.000 | 2.04% |
| 70 | 0.985 | 0.98% | 1.000 | 1.11% |
| 80 | 0.975 | 0.64% | 1.000 | 0.64% |
| 90 | 0.970 | 0.22% | 1.000 | 0.22% |
