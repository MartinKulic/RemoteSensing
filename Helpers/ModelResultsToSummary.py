from pathlib import Path

class Model_Performance:

    def __init__(self):
        self.name = ""
        self.numEpoch = 0
        self.Accuracy = "0"
        self.Precision = "0"
        self.Recall = "0"
        self.Specificity = "0"
        self.F1 = "0"


if __name__ == "__main__":

    EXPERIMENT_DIR=Path("/home/main/repositories/RemoteSensing/MachineLearning/Experiment4_NDWI_water")
    OUTPUT_FILE = EXPERIMENT_DIR / "Models_raw_summaryes.csv"

    dirs = [p for p in EXPERIMENT_DIR.iterdir() if p.is_dir() and p.name.startswith("Model_")]
    models = []

    for d in dirs:
        m = Model_Performance()
        m.name = d.name

        with open(d / "Progress.csv", "r") as f:
            for l in f:
                elements = l.split(",")

                if len(elements) < 2:
                    break
                else:
                    m.numEpoch = elements[0]

        with open(d / "Validation_predictions" / "overall_metrics.csv", "r") as f:
            for l in f:
                elements = l.split(";")
                if len(elements) != 2:
                    continue

                if elements[0].strip() == "Accuracy":
                    m.Accuracy = elements[1].strip()
                elif elements[0].strip() == "Precision":
                    m.Precision = elements[1].strip()
                elif elements[0].strip() == "Recall":
                    m.Recall = elements[1].strip()
                elif elements[0].strip() == "Specificity":
                    m.Specificity = elements[1].strip()
                elif elements[0].strip() == "F1-score":
                    m.F1 = elements[1].strip()

        models.append(m)


    model_name_line = ""
    LL_line = "Learning rate"
    epochs_line = "Epochs"
    Accuracy_line = "Accuracy"
    Precision_line = "Precision"
    Recall_line = "Recall"
    Specificity_line = "Specificity"
    F1_line = "F1-score"

    for m in models:
        model_name_line = model_name_line + f";{m.name}"
        LL_line = LL_line + f";0.001"
        epochs_line = epochs_line + f";{m.numEpoch}"
        Accuracy_line = Accuracy_line + f";{m.Accuracy}"
        Precision_line = Precision_line + f";{m.Precision}"
        Recall_line = Recall_line + f";{m.Recall}"
        Specificity_line = Specificity_line + f";{m.Specificity}"
        F1_line = F1_line + f";{m.F1}"

    lines = [ model_name_line, LL_line, epochs_line, Accuracy_line, Precision_line, Recall_line, Specificity_line, F1_line ]

    with open(OUTPUT_FILE, "w") as f:
        f.write("\n".join(lines) + "\n")
        # f.write(model_name_line + "\n")
        # f.write(LL_line + "\n")
        # f.write(epochs_line + "\n")






