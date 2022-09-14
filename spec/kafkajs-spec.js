const fixed_width = require("../fixed-width");

let _FixedWidth;

fixed_width({
    nodes: {
        registerType: (name, _class) => {
            _FixedWidth = _class;
        },
        createNode: jasmine.createSpy("createNode").and.callFake((self, conf) => {
            self.on = jasmine.createSpy("on");
            self.send = jasmine.createSpy("send");
            self.fire = function (event_name, msg, done) {
                this.on.calls.mostRecent().args[1](msg, this.send, done);
            }
        }),
    }
});

const FixedWidth = _FixedWidth;


describe("Unit tests for the fixed-width node-red node", () => {

    it("raises an error if the data doesn't match the given description", () => {

        const basic_node = new FixedWidth({
            description: '[{"width": 5, "name": "column1"}]',
        });
        const done = jasmine.createSpy("done");

        basic_node.fire("input", {payload: "12345"}, done);

        expect(done).toHaveBeenCalledOnceWith();
    });

    it("raises an error if the data doesn't match the given description", () => {

        const basic_node = new FixedWidth({
            description: '[{"width": 5, "name": "column1"}]',
        });
        const done = jasmine.createSpy("done");

        basic_node.fire("input", {payload: ""}, done);

        expect(done).toHaveBeenCalledOnceWith();
    });

})
